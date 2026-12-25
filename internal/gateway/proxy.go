package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/yamux"

	"portpool/internal/config"
	"portpool/internal/protocol"
	"portpool/internal/tunnel"
)

const (
	maxAttempts    = 3
	replyTimeout   = 10 * time.Second
	maxRespHeaders = 1 << 20
)

type stateKey struct{}

// reqState đi theo một request qua các lần giao cho worker.
type reqState struct {
	cfg     *config.Gateway
	svc     *config.Service
	id      string
	target  string
	headers map[string]string
	ticket  ticket

	body   []byte      // body đã giữ trong RAM, gửi lại được
	stream *clientBody // body lớn, chỉ gửi được một lần
	length int64       // Content-Length của stream, -1 nếu không rõ

	uploads sync.WaitGroup
	agent   string
	retries int
}

func newReverseProxy(g *Gateway) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			rs := pr.In.Context().Value(stateKey{}).(*reqState)
			h := pr.Out.Header
			for k := range h {
				if strings.HasPrefix(k, "X-Portpool-") {
					delete(h, k)
				}
			}
			for k, v := range rs.headers {
				if v == "" {
					h.Del(k)
				} else {
					h.Set(k, v)
				}
			}
			h.Del("Expect") // gateway đã tự trả lời 100-continue cho client
		},
		Transport:     g,
		FlushInterval: -1,
		ErrorLog:      discardLog,
		ModifyResponse: func(resp *http.Response) error {
			rs := resp.Request.Context().Value(stateKey{}).(*reqState)
			resp.Header.Del("X-Portpool-Error")
			if resp.Header.Get("X-Request-Id") == "" {
				resp.Header.Set("X-Request-Id", rs.id)
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			rs := r.Context().Value(stateKey{}).(*reqState)
			var e *gwError
			if !errors.As(err, &e) {
				if r.Context().Err() != nil { // client đã bỏ đi
					w.(*statusWriter).status = 499
					panic(http.ErrAbortHandler)
				}
				e = errWorkerLost
			}
			g.log.Warn("không phục vụ được request", "service", rs.svc.Name, "agent", rs.agent, "code", e.code, "request_id", rs.id, "err", err)
			writeError(w, e, rs.id)
		},
	}
}

// ServeHTTP nhận request từ client.
func (g *Gateway) ServeHTTP(w0 http.ResponseWriter, r *http.Request) {
	start := time.Now()
	cfg := g.cfg.Load()
	id := requestID(cfg, r)
	svc, target, prefix, e := match(cfg, r)
	rc := http.NewResponseController(w0)
	if r.ContentLength != 0 && (e != nil || r.ContentLength > svc.MaxBody) {
		// Từ chối mà không đọc body: giới hạn thời gian server bỏ qua phần còn lại.
		rc.SetReadDeadline(time.Now().Add(5 * time.Second))
	}
	if e != nil {
		g.metrics.request("", e.status, 0)
		writeError(w0, e, id)
		return
	}
	w := &statusWriter{ResponseWriter: w0, rc: rc, idle: svc.Idle}
	rs := &reqState{cfg: cfg, svc: svc, id: id, target: target, headers: forwardHeaders(cfg, r, prefix, id)}
	defer func() {
		if rs.stream != nil {
			rs.stream.stop() // phải xong trước khi kết nối này nhận request kế tiếp
			rs.uploads.Wait()
		}
		w.done()
		status := w.status
		if status == 0 {
			status = http.StatusSwitchingProtocols
			if r.Context().Err() != nil && r.Header.Get("Upgrade") == "" {
				status = 499
			}
		}
		g.metrics.request(svc.Name, status, rs.ticket.waited)
		g.log.Debug("request", "service", svc.Name, "agent", rs.agent, "method", r.Method, "status", status,
			"ms", time.Since(start).Milliseconds(), "queued_ms", rs.ticket.waited.Milliseconds(), "retries", rs.retries, "request_id", id)
	}()

	if r.ContentLength > svc.MaxBody {
		writeError(w, errBodyTooLarge, id)
		return
	}
	if r.ContentLength != 0 && r.Body != nil && r.Body != http.NoBody {
		cb := &clientBody{r: http.MaxBytesReader(w0, r.Body, svc.MaxBody), rc: rc, idle: svc.Idle}
		if r.ContentLength > 0 && r.ContentLength <= svc.RetryBodyMax {
			// Đọc hết trước khi xin slot, để client chậm không giữ chỗ của worker.
			var buf bytes.Buffer
			if _, err := io.CopyN(&buf, cb, r.ContentLength); err != nil {
				writeError(w, errBodyRead, id)
				return
			}
			io.Copy(io.Discard, cb) // tới EOF để server bắt đầu theo dõi client ngắt kết nối
			rs.body = buf.Bytes()
		} else {
			rs.stream, rs.length = cb, r.ContentLength
			rc.EnableFullDuplex()
		}
	}
	pr := r.WithContext(context.WithValue(r.Context(), stateKey{}, rs))
	pr.Body = http.NoBody // body đi qua rs; ReverseProxy đóng body thật có thể treo vì chờ client
	g.proxy.ServeHTTP(w, pr)
}

// tryError cho biết một lần giao thất bại có gửi lại được không.
type tryError struct {
	err   error
	sent  bool // service có thể đã nhận request
	final *gwError
}

// RoundTrip giao request cho một worker, đổi worker khi an toàn.
func (g *Gateway) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	rs := ctx.Value(stateKey{}).(*reqState)
	for attempt := 1; ; attempt++ {
		l, err := g.sched.acquire(ctx, rs.svc, &rs.ticket)
		if err != nil {
			return nil, err
		}
		rs.agent = l.w.sess.agent
		resp, te := g.try(ctx, req, rs, l)
		if te == nil {
			return resp, nil
		}
		g.log.Debug("worker không nhận được request", "service", rs.svc.Name, "agent", rs.agent, "sent", te.sent, "err", te.err, "request_id", rs.id)
		switch {
		case te.final != nil:
			return nil, te.final
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case te.sent && (!rs.svc.Retry || rs.stream != nil):
			return nil, errWorkerLost
		case attempt == maxAttempts:
			return nil, errWorkerFailed
		}
		rs.retries++
		g.metrics.retry(rs.svc.Name)
	}
}

func (g *Gateway) try(ctx context.Context, req *http.Request, rs *reqState, l *lease) (*http.Response, *tryError) {
	st, err := l.w.sess.conn.OpenStream()
	if err != nil {
		l.penalize(time.Second)
		l.release()
		return nil, &tryError{err: err}
	}
	x := &exchange{st: st, lease: l, idle: rs.svc.Idle}
	x.stopCtx = context.AfterFunc(ctx, func() { tunnel.Abort(st) })
	fail := func(te *tryError) (*http.Response, *tryError) {
		x.close()
		return nil, te
	}

	host := l.host
	if host == "" {
		host = req.Host
	}
	open, _ := json.Marshal(protocol.Open{Service: rs.svc.Name, RequestID: rs.id})
	open = append(open, '\n')
	head := requestHead(req, rs, host)

	streaming := rs.stream != nil
	go func() {
		if streaming {
			st.Write(open)
			return
		}
		if _, err := st.Write(append(open, head...)); err == nil && len(rs.body) > 0 {
			st.Write(rs.body)
		}
	}()

	lim := &limitReader{r: st, n: maxRespHeaders}
	br := bufio.NewReaderSize(lim, protocol.MaxOpenLine)
	st.SetReadDeadline(time.Now().Add(replyTimeout))
	var reply protocol.Reply
	if err := protocol.ReadLine(br, &reply); err != nil {
		l.penalize(time.Second)
		return fail(&tryError{err: fmt.Errorf("chờ agent trả lời: %w", err), sent: !streaming})
	}
	if !reply.OK {
		wait := time.Second
		if reply.Code == protocol.CodeBusy {
			wait = 100 * time.Millisecond
		}
		l.penalize(wait)
		return fail(&tryError{err: fmt.Errorf("agent từ chối: %s %s", reply.Code, reply.Message)})
	}
	st.SetReadDeadline(time.Time{})
	if ctx.Err() != nil {
		return fail(&tryError{err: ctx.Err(), sent: true})
	}

	// first_byte tính từ lúc gửi xong phần body cuối cùng.
	wd := newWatchdog(rs.svc.FirstByte, st)
	var bodyErr atomic.Pointer[error]
	if streaming {
		rs.uploads.Add(1)
		go func() {
			defer rs.uploads.Done()
			if err := sendStream(st, head, rs, wd.touch); err != nil {
				bodyErr.Store(&err)
				tunnel.Abort(st)
			}
		}()
	}
	resp, err := readResponse(br, req)
	timedOut := wd.stop()
	if err != nil {
		if streaming && ctx.Err() != nil {
			rs.uploads.Wait() // lỗi đọc body cũng hủy ctx, chờ để biết nguyên nhân thật
		}
		if p := bodyErr.Load(); p != nil {
			var tooBig *http.MaxBytesError
			if errors.As(*p, &tooBig) {
				return fail(&tryError{err: *p, final: errBodyTooLarge})
			}
			var ce *clientReadError
			var ne net.Error
			if errors.As(*p, &ce) && (ctx.Err() == nil || (errors.As(ce.error, &ne) && ne.Timeout())) {
				return fail(&tryError{err: *p, final: errBodyRead})
			}
		}
		if timedOut {
			return fail(&tryError{err: err, final: errUpstreamTimeout})
		}
		return fail(&tryError{err: fmt.Errorf("đọc response: %w", err), sent: true})
	}
	if timedOut {
		return fail(&tryError{err: errUpstreamTimeout, final: errUpstreamTimeout})
	}
	lim.n = math.MaxInt64

	if resp.StatusCode == http.StatusSwitchingProtocols {
		resp.Body = newUpgraded(x, br)
		return resp, nil
	}
	resp.Body = &respBody{x: x, r: resp.Body, untilClose: resp.ContentLength < 0 && len(resp.TransferEncoding) == 0}
	return resp, nil
}

// requestHead dựng dòng đầu và header, giữ nguyên từng byte của đường dẫn.
func requestHead(req *http.Request, rs *reqState, host string) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "%s %s HTTP/1.1\r\nHost: %s\r\n", req.Method, rs.target, host)
	if req.Header.Get("Upgrade") == "" { // ReverseProxy chỉ giữ Upgrade khi nâng cấp giao thức
		b.WriteString("Connection: close\r\n")
	}
	switch {
	case rs.stream != nil && rs.length >= 0:
		fmt.Fprintf(&b, "Content-Length: %d\r\n", rs.length)
	case rs.stream != nil:
		b.WriteString("Transfer-Encoding: chunked\r\n")
	case len(rs.body) > 0:
		fmt.Fprintf(&b, "Content-Length: %d\r\n", len(rs.body))
	case req.Method == http.MethodPost || req.Method == http.MethodPut || req.Method == http.MethodPatch:
		b.WriteString("Content-Length: 0\r\n")
	}
	skip := map[string]bool{"Host": true, "Content-Length": true, "Transfer-Encoding": true, "Trailer": true, "Te": true}
	if len(req.Header.Values("User-Agent")) == 1 && req.Header.Get("User-Agent") == "" {
		skip["User-Agent"] = true
	}
	req.Header.WriteSubset(&b, skip)
	b.WriteString("\r\n")
	return b.Bytes()
}

func sendStream(st io.Writer, head []byte, rs *reqState, touch func()) error {
	if _, err := st.Write(head); err != nil {
		return err
	}
	src := io.TeeReader(rs.stream, writerFunc(func(p []byte) (int, error) { touch(); return len(p), nil }))
	if rs.length >= 0 {
		_, err := io.CopyN(st, src, rs.length)
		touch()
		return err
	}
	cw := httputil.NewChunkedWriter(st)
	if _, err := io.Copy(cw, src); err != nil {
		return err
	}
	if err := cw.Close(); err != nil {
		return err
	}
	_, err := io.WriteString(st, "\r\n")
	touch()
	return err
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func readResponse(br *bufio.Reader, req *http.Request) (*http.Response, error) {
	for {
		resp, err := http.ReadResponse(br, req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode >= 200 || resp.StatusCode == http.StatusSwitchingProtocols {
			return resp, nil
		}
	}
}

type limitReader struct {
	r io.Reader
	n int64
}

func (l *limitReader) Read(p []byte) (int, error) {
	if l.n <= 0 {
		return 0, errors.New("header của response quá lớn")
	}
	if int64(len(p)) > l.n {
		p = p[:l.n]
	}
	n, err := l.r.Read(p)
	l.n -= int64(n)
	return n, err
}

// exchange là một stream đang phục vụ một request, giữ slot tới khi agent đóng xong.
type exchange struct {
	st      *yamux.Stream
	lease   *lease
	idle    time.Duration
	stopCtx func() bool
	once    sync.Once
}

func (x *exchange) close() {
	x.once.Do(func() {
		x.stopCtx()
		tunnel.Abort(x.st)
		go func() {
			x.st.SetReadDeadline(time.Now().Add(5 * time.Second))
			io.Copy(io.Discard, x.st)
			x.lease.release()
		}()
	})
}

type respBody struct {
	x          *exchange
	r          io.Reader
	untilClose bool // độ dài chỉ xác định bằng việc đóng kết nối
}

func (b *respBody) Read(p []byte) (int, error) {
	b.x.st.SetReadDeadline(time.Now().Add(b.x.idle))
	n, err := b.r.Read(p)
	if err == io.EOF && b.untilClose && b.x.lease.w.sess.conn.IsClosed() {
		err = io.ErrUnexpectedEOF // agent chết, không phải service gửi xong
	}
	return n, err
}

func (b *respBody) Close() error {
	b.x.close()
	return nil
}

// upgraded là kết nối hai chiều sau 101, ví dụ WebSocket.
type upgraded struct {
	x  *exchange
	r  io.Reader
	wd *watchdog
}

func newUpgraded(x *exchange, r io.Reader) *upgraded {
	return &upgraded{x, r, newWatchdog(x.idle, x.st)}
}

func (u *upgraded) Read(p []byte) (int, error) {
	n, err := u.r.Read(p)
	u.wd.touch()
	return n, err
}

func (u *upgraded) Write(p []byte) (int, error) {
	n, err := u.x.st.Write(p)
	u.wd.touch()
	return n, err
}

func (u *upgraded) Close() error {
	u.wd.stop()
	u.x.close()
	return nil
}

// watchdog ngắt stream nếu quá lâu không có touch.
type watchdog struct {
	mu    sync.Mutex
	d     time.Duration
	t     *time.Timer
	done  bool
	fired bool
}

func newWatchdog(d time.Duration, st *yamux.Stream) *watchdog {
	w := &watchdog{d: d}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.t = time.AfterFunc(d, func() {
		w.mu.Lock()
		fire := !w.done
		w.fired, w.done = w.fired || fire, true
		w.mu.Unlock()
		if fire {
			tunnel.Abort(st)
		}
	})
	return w
}

func (w *watchdog) touch() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.done {
		w.t.Reset(w.d)
	}
}

// stop dừng hẳn và cho biết đã từng hết giờ chưa.
func (w *watchdog) stop() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.done = true
	w.t.Stop()
	return w.fired
}

type clientReadError struct{ error }

func (e *clientReadError) Unwrap() error { return e.error }

// clientBody đọc body từ client, ngắt nếu client im lặng quá lâu.
type clientBody struct {
	r    io.Reader
	rc   *http.ResponseController
	idle time.Duration

	mu      sync.Mutex
	stopped bool
	eof     bool
}

func (c *clientBody) Read(p []byte) (int, error) {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return 0, &clientReadError{http.ErrBodyReadAfterClose}
	}
	c.rc.SetReadDeadline(time.Now().Add(c.idle))
	c.mu.Unlock()

	n, err := c.r.Read(p)

	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case err == io.EOF:
		c.eof = true
	case err != nil: // không đọc tiếp được nữa, kể cả khi server muốn bỏ qua phần còn lại
		c.stopped = true
		c.rc.SetReadDeadline(time.Now().Add(-time.Second))
		return n, &clientReadError{err}
	}
	if !c.stopped {
		c.rc.SetReadDeadline(time.Time{})
	}
	return n, err
}

// stop đánh thức Read đang chờ và cấm đọc tiếp.
func (c *clientBody) stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopped = true
	if !c.eof {
		c.rc.SetReadDeadline(time.Now().Add(-time.Second))
	}
}

// statusWriter ghi lại mã trả về và ngắt client nhận quá chậm.
type statusWriter struct {
	http.ResponseWriter
	rc     *http.ResponseController
	idle   time.Duration
	status int
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) WriteHeader(code int) {
	if code >= 200 && w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	w.rc.SetWriteDeadline(time.Now().Add(w.idle))
	return w.ResponseWriter.Write(p)
}

func (w *statusWriter) done() { w.rc.SetWriteDeadline(time.Time{}) }
