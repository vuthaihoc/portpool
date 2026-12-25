// Package agent nối máy worker tới gateway và chuyển request vào port local.
package agent

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/hashicorp/yamux"

	"portpool/internal/config"
	"portpool/internal/protocol"
	svc "portpool/internal/service"
	"portpool/internal/tunnel"
)

const dialTimeout = 3 * time.Second

type service struct {
	cfg    config.AgentService
	used   int
	ready  bool
	cancel context.CancelFunc // dừng health check
}

// Agent là một tiến trình agent.
type Agent struct {
	path     string
	log      *slog.Logger
	cfg      atomic.Pointer[config.Agent]
	instance string
	base     context.Context // sống cùng Agent, dùng cho health check

	mu       sync.Mutex
	services map[string]*service
	limits   map[string]*int // số đang dùng
	active   int

	changed   chan struct{}
	connected atomic.Bool
}

// New đọc config và bắt đầu health check, chưa kết nối.
func New(path string, log *slog.Logger) (*Agent, error) {
	cfg, err := config.LoadAgent(path)
	if err != nil {
		return nil, err
	}
	a := &Agent{
		path: path, log: log, instance: protocol.RandomID(16), base: context.Background(),
		services: map[string]*service{}, limits: map[string]*int{}, changed: make(chan struct{}, 1),
	}
	a.apply(cfg)
	return a, nil
}

// Connected cho biết agent đang có phiên với gateway.
func (a *Agent) Connected() bool { return a.connected.Load() }

// Reload nạp lại agent.yaml. File lỗi thì giữ config đang chạy.
func (a *Agent) Reload() error {
	cfg, err := config.LoadAgent(a.path)
	if err != nil {
		return err
	}
	if old := a.cfg.Load(); cfg.Gateway != old.Gateway || cfg.Token != old.Token || cfg.Insecure != old.Insecure {
		a.log.Warn("gateway và token chỉ đổi khi khởi động lại")
		cfg.Gateway, cfg.Token, cfg.Insecure = old.Gateway, old.Token, old.Insecure
	}
	a.apply(cfg)
	a.log.Info("đã nạp lại config")
	return nil
}

func (a *Agent) apply(cfg *config.Agent) {
	for _, w := range cfg.Warnings {
		a.log.Warn(w)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cfg.Store(cfg)
	for name := range cfg.Limits {
		if a.limits[name] == nil {
			a.limits[name] = new(int)
		}
	}
	for name, s := range a.services {
		if _, ok := cfg.Services[name]; !ok {
			s.cancel()
			delete(a.services, name) // request đang chạy vẫn giữ con trỏ riêng
		}
	}
	for name, sc := range cfg.Services {
		s := a.services[name]
		if s == nil {
			s = &service{}
			a.services[name] = s
		} else if o := s.cfg; o.Addr == sc.Addr && o.TLS == sc.TLS && o.TLSSkipVerify == sc.TLSSkipVerify && o.Host == sc.Host && o.Health == sc.Health {
			s.cfg = sc
			continue
		} else {
			s.cancel()
			s.ready = false
		}
		s.cfg = sc
		ctx, cancel := context.WithCancel(a.base)
		s.cancel = cancel
		go a.health(ctx, s, sc)
	}
	a.notify()
}

func (a *Agent) notify() {
	select {
	case a.changed <- struct{}{}:
	default:
	}
}

// health kiểm tra một service cho tới khi ctx bị hủy.
func (a *Agent) health(ctx context.Context, s *service, sc config.AgentService) {
	probe := newProbe(sc)
	fails := 0
	for {
		err := probe(ctx)
		if ctx.Err() != nil {
			return
		}
		a.mu.Lock()
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() && s.used >= s.cfg.Cap {
			err = nil // bận hết worker nên trả lời chậm, không phải hỏng
			if !s.ready {
				err = ne
			}
		}
		was := s.ready
		if err == nil {
			fails, s.ready = 0, true
		} else if fails++; fails >= sc.Health.Fails {
			s.ready = false
		}
		now := s.ready
		a.mu.Unlock()
		if now != was {
			if now {
				a.log.Info("service sẵn sàng", "service", sc.Name)
			} else {
				a.log.Warn("service không đạt health check, ngừng nhận việc", "service", sc.Name, "err", err)
			}
			a.notify()
		} else if err != nil && !now && fails == 1 {
			a.log.Warn("service chưa sẵn sàng", "service", sc.Name, "err", err)
		}
		wait := sc.Health.Interval
		if !now { // kiểm tra dày hơn để nhận lại việc sớm
			wait = min(wait, 2*time.Second)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func tlsConfig(sc config.AgentService) *tls.Config {
	name := sc.Host
	if h, _, err := net.SplitHostPort(name); err == nil {
		name = h
	}
	if name == "" {
		name, _, _ = net.SplitHostPort(sc.Addr)
	}
	return &tls.Config{ServerName: name, InsecureSkipVerify: sc.TLSSkipVerify, NextProtos: []string{"http/1.1"}}
}

func dial(ctx context.Context, sc config.AgentService, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	c, err := (&net.Dialer{}).DialContext(ctx, "tcp", sc.Addr)
	if err != nil || !sc.TLS {
		return c, err
	}
	tc := tls.Client(c, tlsConfig(sc))
	if err := tc.HandshakeContext(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return tc, nil
}

func newProbe(sc config.AgentService) func(context.Context) error {
	if sc.Health.Path == "" {
		return func(ctx context.Context) error {
			c, err := dial(ctx, sc, sc.Health.Timeout)
			if err == nil {
				c.Close()
			}
			return err
		}
	}
	client := &http.Client{
		Timeout: sc.Health.Timeout,
		Transport: &http.Transport{
			DisableKeepAlives: true, // không giữ chỗ một worker của service
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dial(ctx, sc, sc.Health.Timeout)
			},
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return func(ctx context.Context) error {
		// DialContext đã lo TLS, nên URL luôn là http.
		req, err := http.NewRequestWithContext(ctx, "GET", "http://"+sc.Addr+sc.Health.Path, nil)
		if err != nil {
			return err
		}
		if sc.Host != "" {
			req.Host = sc.Host
		}
		req.Header.Set("User-Agent", "portpool-health")
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return fmt.Errorf("health check trả về %d", resp.StatusCode)
		}
		return nil
	}
}

func (a *Agent) declaration() (map[string]int, map[string]protocol.ServiceDecl) {
	a.mu.Lock()
	defer a.mu.Unlock()
	d := map[string]protocol.ServiceDecl{}
	for n, s := range a.services {
		d[n] = protocol.ServiceDecl{Cap: s.cfg.Cap, RPS: s.cfg.RPS, Limit: s.cfg.Limit, Host: s.cfg.Host, Ready: s.ready}
	}
	return a.cfg.Load().Limits, d
}

// Run giữ kết nối tới gateway cho tới khi ctx bị hủy, rồi làm nốt việc đang chạy.
func (a *Agent) Run(ctx context.Context) {
	defer func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		for _, s := range a.services {
			s.cancel()
		}
	}()
	backoff := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		retry, err := a.session(ctx)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			backoff = time.Second
		}
		wait := time.Duration(float64(backoff) * (0.8 + 0.4*rand.Float64()))
		if retry > 0 {
			wait = retry
		} else {
			backoff = min(backoff*2, 30*time.Second)
		}
		svc.SetStatus("chưa kết nối gateway: " + strings.ReplaceAll(err.Error(), "\n", " "))
		a.log.Warn("mất kết nối tới gateway, sẽ nối lại", "after", wait.Round(100*time.Millisecond), "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

// session chạy một kết nối. retry > 0 là thời gian chờ do gateway hoặc loại lỗi quy định.
func (a *Agent) session(ctx context.Context) (retry time.Duration, err error) {
	cfg := a.cfg.Load()
	dctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ws, resp, err := websocket.Dial(dctx, cfg.Gateway, &websocket.DialOptions{
		HTTPClient:      &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		HTTPHeader:      http.Header{"Authorization": {"Bearer " + cfg.Token}, "User-Agent": {"portpool/" + protocol.Version}},
		Subprotocols:    []string{protocol.Subprotocol},
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		if resp != nil {
			switch resp.StatusCode {
			case http.StatusUnauthorized:
				return time.Minute, errors.New("gateway từ chối token: sai hoặc đã bị thu hồi")
			case http.StatusUpgradeRequired:
				return time.Minute, fmt.Errorf("gateway không hỗ trợ giao thức %s, cần nâng cấp gateway hoặc agent", protocol.Subprotocol)
			}
		}
		return 0, err
	}
	if ws.Subprotocol() != protocol.Subprotocol {
		ws.CloseNow()
		return time.Minute, errors.New("địa chỉ này không phải cổng agent của portpool")
	}
	conn, err := tunnel.Client(ws)
	if err != nil {
		ws.CloseNow()
		return 0, err
	}
	defer conn.Close()
	ctl, err := conn.OpenStream()
	if err != nil {
		return 0, err
	}
	var wmu sync.Mutex
	send := func(m *protocol.Message) error {
		wmu.Lock()
		defer wmu.Unlock()
		ctl.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return protocol.WriteMessage(ctl, m)
	}

	select { // bản khai báo sắp gửi đã là mới nhất
	case <-a.changed:
	default:
	}
	limits, decl := a.declaration()
	seq := int64(1)
	if err := send(&protocol.Message{Type: protocol.TypeHello, AgentVersion: protocol.Version, InstanceID: a.instance, Seq: seq, Limits: limits, Declared: decl}); err != nil {
		return 0, err
	}
	br := bufio.NewReaderSize(ctl, protocol.MaxControlLine)
	ctl.SetReadDeadline(time.Now().Add(15 * time.Second))
	m, err := protocol.ReadMessage(br)
	if err != nil {
		return 0, fmt.Errorf("chờ gateway trả lời: %w", err)
	}
	ctl.SetReadDeadline(time.Time{})
	if m.Type == protocol.TypeError {
		return time.Duration(m.RetryAfterMS) * time.Millisecond, fmt.Errorf("gateway: %s (%s)", m.Text, m.Code)
	}
	if m.Type != protocol.TypeWelcome {
		return 0, fmt.Errorf("bản tin %q không đúng thứ tự", m.Type)
	}
	a.log.Info("đã kết nối gateway", "agent", m.Agent, "session", m.SessionID, "gateway_version", m.GatewayVersion)
	a.logResults(m.Results)
	a.connected.Store(true)
	defer a.connected.Store(false)
	svc.SetStatus(fmt.Sprintf("%s (agent %s)", svc.StatusConnected, m.Agent))

	go func() {
		for {
			st, err := conn.AcceptStream()
			if err != nil {
				return
			}
			go a.serve(st)
		}
	}()

	timeout := time.Duration(m.PingTimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	type end struct {
		retry time.Duration
		err   error
	}
	ended := make(chan end, 1)
	acked := make(chan struct{}, 1)
	go func() {
		for {
			m, err := protocol.ReadMessage(br)
			if err != nil {
				if err == io.EOF {
					err = errors.New("kết nối bị đóng")
				}
				ended <- end{err: err}
				return
			}
			switch m.Type {
			case protocol.TypePing:
				send(&protocol.Message{Type: protocol.TypePong, ID: m.ID})
			case protocol.TypeUpdateAck:
				a.logResults(m.Results)
			case protocol.TypeDrainAck:
				select {
				case acked <- struct{}{}:
				default:
				}
			case protocol.TypeGoaway:
				ended <- end{time.Duration(m.RetryAfterMS) * time.Millisecond, errors.New("gateway đang khởi động lại")}
				return
			case protocol.TypeError:
				ended <- end{time.Duration(m.RetryAfterMS) * time.Millisecond, fmt.Errorf("gateway: %s (%s)", m.Text, m.Code)}
				return
			}
		}
	}()

	check := time.NewTicker(time.Second)
	defer check.Stop()
	for {
		select {
		case e := <-ended:
			return e.retry, e.err
		case <-check.C:
			if silent := time.Since(conn.LastRecv()); silent > timeout {
				return 0, fmt.Errorf("gateway im lặng %s", silent.Round(time.Second))
			}
		case <-a.changed:
			seq++
			limits, decl := a.declaration()
			if err := send(&protocol.Message{Type: protocol.TypeUpdate, Seq: seq, Limits: limits, Declared: decl}); err != nil {
				return 0, err
			}
		case <-ctx.Done():
			a.drain(send, acked, func() bool { return conn.IsClosed() })
			return 0, ctx.Err()
		}
	}
}

func (a *Agent) drain(send func(*protocol.Message) error, acked <-chan struct{}, closed func() bool) {
	if send(&protocol.Message{Type: protocol.TypeDrain}) != nil {
		return
	}
	select {
	case <-acked:
	case <-time.After(2 * time.Second):
	}
	deadline := time.Now().Add(a.cfg.Load().ShutdownTimeout)
	a.log.Info("đang dừng, chờ request chạy xong", "active", a.Active())
	for a.Active() > 0 && !closed() {
		if time.Now().After(deadline) {
			a.log.Warn("còn request chưa xong khi hết thời gian chờ", "active", a.Active())
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Active trả số request đang chạy.
func (a *Agent) Active() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.active
}

func (a *Agent) logResults(res map[string]protocol.ServiceResult) {
	names := make([]string, 0, len(res))
	for n := range res {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		r := res[n]
		switch {
		case r.Accepted:
			a.log.Info("service đã đăng ký", "service", n)
		case r.Reason == protocol.ReasonNotAllowed:
			a.log.Error("gateway không cho phép agent này cung cấp service, hãy thêm bằng portpool gen --allow", "service", n)
		case r.Reason == protocol.ReasonUnknownService:
			a.log.Error("gateway chưa khai báo service này trong gateway.yaml", "service", n)
		default:
			a.log.Error("gateway từ chối service", "service", n, "reason", r.Reason)
		}
	}
}

// acquire là lớp chặn thứ hai, phòng khi gateway đếm lệch.
func (a *Agent) acquire(name string) (sc config.AgentService, release func(), refuse *protocol.Reply) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.services[name]
	if s == nil {
		return sc, nil, &protocol.Reply{Code: protocol.CodeUnknownService, Message: "agent không cung cấp " + name}
	}
	if !s.ready {
		return sc, nil, &protocol.Reply{Code: protocol.CodeNotReady, Message: name + " không đạt health check"}
	}
	if s.used >= s.cfg.Cap {
		return sc, nil, &protocol.Reply{Code: protocol.CodeBusy, Message: fmt.Sprintf("%s đang dùng %d/%d", name, s.used, s.cfg.Cap)}
	}
	var lim *int
	if s.cfg.Limit != "" {
		lim = a.limits[s.cfg.Limit]
		if max := a.cfg.Load().Limits[s.cfg.Limit]; *lim >= max {
			return sc, nil, &protocol.Reply{Code: protocol.CodeBusy, Message: fmt.Sprintf("%s đang dùng %d/%d", s.cfg.Limit, *lim, max)}
		}
		*lim++
	}
	s.used++
	a.active++
	return s.cfg, sync.OnceFunc(func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		s.used--
		a.active--
		if lim != nil {
			*lim--
		}
	}), nil
}

// serve chuyển byte giữa một stream và service local.
func (a *Agent) serve(st *yamux.Stream) {
	defer tunnel.Abort(st)
	br := bufio.NewReaderSize(st, protocol.MaxOpenLine)
	st.SetDeadline(time.Now().Add(10 * time.Second))
	var open protocol.Open
	if err := protocol.ReadLine(br, &open); err != nil {
		return
	}
	sc, release, refuse := a.acquire(open.Service)
	if refuse != nil {
		protocol.WriteLine(st, refuse)
		return
	}
	defer release() // chạy trước Abort, để gateway thấy stream đóng là slot đã trống
	c, err := dial(context.Background(), sc, dialTimeout)
	if err != nil {
		a.log.Warn("không mở được kết nối tới service", "service", open.Service, "request_id", open.RequestID, "err", err)
		protocol.WriteLine(st, protocol.Reply{Code: protocol.CodeConnectFailed, Message: err.Error()})
		return
	}
	defer c.Close()
	if err := protocol.WriteLine(st, protocol.Reply{OK: true}); err != nil {
		return
	}
	st.SetDeadline(time.Time{})
	go func() {
		io.Copy(c, br)
		c.Close() // gateway chỉ đóng stream khi đã xong hoặc client bỏ đi
	}()
	io.Copy(st, c)
}
