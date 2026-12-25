package e2e

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"portpool/internal/agent"
	"portpool/internal/config"
)

const oneService = "services:\n  tts:\n    routes: [tts.test, api.test/tts]\n"

func TestRoutingAndHeaders(t *testing.T) {
	t.Parallel()
	e := start(t, "trusted_proxies: [10.0.0.0/8]\nservices:\n  tts:\n    routes: [tts.test, api.test/tts]\n  raw:\n    routes: [api.test/tts/raw]\n    strip_path: false\n")
	echo := func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "%s host=%s xff=%s real=%s proto=%s fhost=%s prefix=%s fwd=%s pp=%s", r.RequestURI, r.Host,
			r.Header.Get("X-Forwarded-For"), r.Header.Get("X-Real-IP"), r.Header.Get("X-Forwarded-Proto"),
			r.Header.Get("X-Forwarded-Host"), r.Header.Get("X-Forwarded-Prefix"), r.Header.Get("Forwarded"), r.Header.Get("X-Portpool-Foo"))
	}
	a, b := serve(t, echo), serve(t, echo)
	e.worker("w1", svc("tts", a, 5, "    host: inner.local\n")+
		fmt.Sprintf("  raw:\n    to: %s\n    cap: 5\n", b.URL))

	r := e.req("GET", "API.test:80", "/tts/a%2Fb//c?x=%20y;z", nil)
	for k, v := range map[string]string{"X-Forwarded-For": "6.6.6.6", "X-Real-IP": "6.6.6.6", "X-Forwarded-Proto": "https",
		"X-Forwarded-Prefix": "/evil", "Forwarded": "for=6.6.6.6", "X-Portpool-Foo": "1", "Connection": "X-Forwarded-For"} {
		r.Header.Set(k, v)
	}
	got := do(r)
	want := "/a%2Fb//c?x=%20y;z host=inner.local xff=127.0.0.1 real=127.0.0.1 proto=http fhost=API.test:80 prefix=/tts fwd= pp="
	if got.body != want {
		t.Fatalf("muốn %q\nnhận %q", want, got.body)
	}
	if got.header.Get("X-Request-Id") == "" {
		t.Fatal("thiếu X-Request-Id")
	}
	for path, want := range map[string]string{"/tts": "/ ", "/tts?a=1": "/?a=1 ", "/tts/raw/x": "/tts/raw/x ", "/tts/rawx": "/rawx "} {
		if got := e.get("api.test", path); !strings.HasPrefix(got.body, want) {
			t.Fatalf("%s: muốn %q, nhận %q", path, want, got.body)
		}
	}
	e.get("api.test", "/ttsx").want(t, 404, "no_route")
	e.get("other.test", "/").want(t, 404, "no_route")
	do(e.req("POST", "other.test", "/", strings.NewReader("abc"))).want(t, 404, "no_route")
	for _, p := range []string{"/tts/../raw", "/tts/%2e%2E/raw", "/tts/..%2fraw", "/tts/..%5craw", "/./tts"} {
		c, err := net.Dial("tcp", e.gw.PublicAddr) // http.Client có thể tự sửa đường dẫn
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(c, "GET %s HTTP/1.1\r\nHost: api.test\r\nConnection: close\r\n\r\n", p)
		b, _ := io.ReadAll(c)
		if !strings.Contains(string(b), "bad_path") {
			t.Fatalf("%s không bị chặn: %s", p, b)
		}
		c.Close()
	}
}

func TestTrustedProxy(t *testing.T) {
	t.Parallel()
	e := start(t, "trusted_proxies: [127.0.0.1, 10.0.0.0/8]\n"+oneService)
	b := serve(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, r.Header.Get("X-Forwarded-For"), "|", r.Header.Get("X-Real-IP"), "|", r.Header.Get("X-Forwarded-Proto"), "|", r.Header.Get("X-Forwarded-Port"), "|", r.Header.Get("X-Request-Id"))
	})
	e.worker("w1", svc("tts", b, 5, ""))
	r := e.req("GET", "tts.test", "/", nil)
	r.Header.Set("X-Forwarded-For", "6.6.6.6, 1.2.3.4, 10.0.0.9")
	r.Header.Set("X-Forwarded-Proto", "https")
	r.Header.Set("X-Request-Id", "abc")
	if got := do(r).body; got != "6.6.6.6, 1.2.3.4, 10.0.0.9, 127.0.0.1|1.2.3.4|https|443|abc" {
		t.Fatal(got)
	}
}

func TestCapAndBalance(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	big, small := serve(t, text("big", 50*time.Millisecond)), serve(t, text("small", 50*time.Millisecond))
	e.worker("big", svc("tts", big, 6, ""))
	e.worker("small", svc("tts", small, 2, ""))
	var wg sync.WaitGroup
	var bad atomic.Int64
	for range 80 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r := e.get("tts.test", "/"); r.status != 200 {
				bad.Add(1)
			}
		}()
	}
	wg.Wait()
	if bad.Load() != 0 {
		t.Fatalf("%d request lỗi", bad.Load())
	}
	if big.peak.Load() != 6 || small.peak.Load() != 2 {
		t.Fatalf("đồng thời cao nhất big=%d small=%d, muốn 6 và 2", big.peak.Load(), small.peak.Load())
	}
	if h := small.hits.Load(); h < 14 || h > 26 {
		t.Fatalf("small nhận %d/80, muốn khoảng 20", h)
	}
}

func TestSharedLimit(t *testing.T) {
	t.Parallel()
	e := start(t, "services:\n  whisper:\n    routes: [w.test]\n  image:\n    routes: [i.test]\n")
	var now, peak atomic.Int64
	h := func(w http.ResponseWriter, r *http.Request) {
		if n := now.Add(1); n > peak.Load() {
			peak.Store(n)
		}
		time.Sleep(30 * time.Millisecond)
		now.Add(-1)
	}
	a, b := serve(t, h), serve(t, h)
	e.worker("w1", "limits:\n  gpu: 3\n"+svc("whisper", a, 3, "    limit: gpu\n")+
		fmt.Sprintf("  image:\n    to: %s\n    cap: 3\n    limit: gpu\n", b.URL))
	var wg sync.WaitGroup
	for i := range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.get([]string{"w.test", "i.test"}[i%2], "/").want(t, 200, "")
		}()
	}
	wg.Wait()
	if peak.Load() != 3 {
		t.Fatalf("đồng thời cao nhất %d, muốn 3", peak.Load())
	}
}

func TestQueueErrors(t *testing.T) {
	t.Parallel()
	e := start(t, oneService+"    queue: { max: 1, timeout: 300ms, no_worker_timeout: 100ms }\n")
	e.get("tts.test", "/").want(t, 503, "no_worker")
	release := make(chan struct{})
	b := serve(t, func(w http.ResponseWriter, r *http.Request) { <-release })
	e.worker("w1", svc("tts", b, 1, ""))
	first := make(chan reply, 1)
	go func() { first <- e.get("tts.test", "/") }()
	e.waitFor("request đầu đang chạy", func() bool { return b.now.Load() == 1 })
	second := make(chan reply, 1)
	go func() { second <- e.get("tts.test", "/") }()
	e.waitFor("request hai đang chờ", func() bool { return e.status().Queues["tts"] == 1 })
	r := e.get("tts.test", "/")
	r.want(t, 503, "queue_full")
	if r.header.Get("Retry-After") == "" {
		t.Fatal("thiếu Retry-After")
	}
	(<-second).want(t, 503, "queue_timeout")
	close(release)
	(<-first).want(t, 200, "")
}

// Service chết nhưng health check chưa kịp biết: phải chuyển sang máy khác.
func TestConnectFailedMovesOn(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	dead, ok := serve(t, text("dead", 0)), serve(t, text("ok", 0))
	slow := strings.Replace(svc("tts", dead, 10, ""), "interval: 100ms", "interval: 1h", 1)
	e.worker("dead", slow)
	e.worker("ok", svc("tts", ok, 1, ""))
	dead.CloseClientConnections()
	dead.Listener.Close()
	for range 10 {
		r := e.get("tts.test", "/")
		r.want(t, 200, "")
		if r.body != "ok" {
			t.Fatal(r.body)
		}
	}
}

// Worker mất mạng đột ngột khi đang xử lý.
func TestWorkerLost(t *testing.T) {
	t.Parallel()
	for _, retry := range []bool{false, true} {
		t.Run(fmt.Sprint("retry=", retry), func(t *testing.T) {
			t.Parallel()
			e := start(t, oneService+fmt.Sprintf("    retry: %v\n", retry))
			hang, ok := serve(t, func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
			}), serve(t, func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				w.Write(b)
			})
			l := newLink(t, e.gw.AgentAddr)
			e.worker("hang", svc("tts", hang, 1, ""), l.addr)
			res := make(chan reply, 1)
			go func() { res <- do(e.req("POST", "tts.test", "/", strings.NewReader("xin chào"))) }()
			e.waitFor("request tới worker", func() bool { return hang.now.Load() == 1 })
			e.worker("ok", svc("tts", ok, 1, ""))
			start := time.Now()
			l.frozen.Store(true)
			r := <-res
			if d := time.Since(start); d > 3*time.Second {
				t.Fatalf("phát hiện quá chậm: %s", d)
			}
			if retry {
				r.want(t, 200, "")
				if r.body != "xin chào" {
					t.Fatalf("body gửi lại sai: %q", r.body)
				}
			} else {
				r.want(t, 502, "worker_lost")
				if ok.hits.Load() != 0 {
					t.Fatal("không được gửi lại khi retry: false")
				}
			}
		})
	}
}

// Mất ping thì ngừng giao việc, có lại thì giao tiếp mà không ngắt phiên.
func TestSuspectThenRecover(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	b := serve(t, text("a", 0))
	l := newLink(t, e.gw.AgentAddr)
	e.worker("a", svc("tts", b, 5, ""), l.addr)
	session := e.status().Workers[0].Session
	l.frozen.Store(true)
	e.waitFor("bị nghi ngờ", func() bool { w := e.status().Workers; return len(w) == 1 && w[0].State == "suspect" })
	l.frozen.Store(false)
	e.waitFor("hồi phục", func() bool { w := e.status().Workers; return len(w) == 1 && w[0].State == "ok" })
	if e.status().Workers[0].Session != session {
		t.Fatal("phiên bị thay dù chỉ chập chờn")
	}
	e.get("tts.test", "/").want(t, 200, "")
	// Đứt hẳn rồi có mạng lại: agent tự nối.
	l.frozen.Store(true)
	e.waitFor("bị loại", func() bool { return len(e.status().Workers) == 0 })
	l.frozen.Store(false)
	e.waitFor("nối lại", func() bool { return len(e.status().Workers) == 1 && e.get("tts.test", "/").status == 200 })
}

func TestStreaming(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	next := make(chan struct{})
	b := serve(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := range 3 {
			fmt.Fprintf(w, "data: %d\n", i)
			w.(http.Flusher).Flush()
			<-next
		}
	})
	e.worker("a", svc("tts", b, 1, ""))
	resp, err := http.DefaultClient.Do(e.req("GET", "tts.test", "/", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	br := bufio.NewReader(resp.Body)
	for i := range 3 {
		if line, err := br.ReadString('\n'); line != fmt.Sprintf("data: %d\n", i) {
			t.Fatal(line, err) // mỗi dòng phải tới ngay, trước khi service gửi dòng sau
		}
		next <- struct{}{}
	}
}

func TestWebSocket(t *testing.T) {
	t.Parallel()
	e := start(t, oneService+"    timeouts: { idle: 400ms }\n")
	b := serve(t, func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		for {
			typ, m, err := c.Read(context.Background())
			if err != nil {
				return
			}
			c.Write(context.Background(), typ, append([]byte("echo "), m...))
		}
	})
	e.worker("a", svc("tts", b, 1, ""))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws://"+e.gw.PublicAddr+"/ws", &websocket.DialOptions{Host: "tts.test"})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 6 { // dài hơn idle, nhưng luôn có dữ liệu
		msg := fmt.Sprint(i)
		c.Write(ctx, websocket.MessageText, []byte(msg))
		if _, m, err := c.Read(ctx); err != nil || string(m) != "echo "+msg {
			t.Fatal(string(m), err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if e.inFlight("a", "tts") != 1 {
		t.Fatal("WebSocket phải giữ slot")
	}
	if _, _, err := c.Read(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("phải bị ngắt khi im lặng quá idle", err)
	}
	e.waitFor("trả slot", func() bool { return e.inFlight("a", "tts") == 0 })
}

func TestUploads(t *testing.T) {
	t.Parallel()
	e := start(t, oneService+"    max_body: 8MB\n    retry_body_max: 64KB\n")
	b := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/early" {
			http.Error(w, "không nhận", 403)
			return
		}
		n, err := io.Copy(io.Discard, r.Body)
		fmt.Fprint(w, n, " ", r.ContentLength, " ", err)
	})
	e.worker("a", svc("tts", b, 2, ""))
	mk := func(n int) []byte { return bytes.Repeat([]byte("x"), n) }
	for _, n := range []int{0, 1, 64 << 10, 64<<10 + 1, 5 << 20} {
		if r := do(e.req("POST", "tts.test", "/", bytes.NewReader(mk(n)))); r.body != fmt.Sprintf("%d %d <nil>", n, n) {
			t.Fatalf("%d: %+v", n, r)
		}
	}
	chunked := func(n int) io.Reader { return io.MultiReader(bytes.NewReader(mk(n))) }
	if r := do(e.req("POST", "tts.test", "/", chunked(3<<20))); r.body != fmt.Sprintf("%d -1 <nil>", 3<<20) {
		t.Fatalf("chunked: %+v", r)
	}
	do(e.req("POST", "tts.test", "/", bytes.NewReader(mk(9<<20)))).want(t, 413, "body_too_large")
	if r := do(e.req("POST", "tts.test", "/", chunked(9<<20))); r.err == nil {
		r.want(t, 413, "body_too_large")
	}
	// Service trả lời sớm khi client chưa gửi hết.
	if r := do(e.req("POST", "tts.test", "/early", bytes.NewReader(mk(6<<20)))); r.err == nil && r.status != 403 {
		t.Fatalf("early: %+v", r)
	}
	e.waitFor("trả hết slot", func() bool { return e.inFlight("a", "tts") == 0 })
	for range 5 { // các kết nối dùng lại vẫn phải lành
		do(e.req("POST", "tts.test", "/", bytes.NewReader(mk(100<<10)))).want(t, 200, "")
	}
}

// Client khai Content-Length rồi im lặng không được giữ slot mãi.
func TestStalledUpload(t *testing.T) {
	t.Parallel()
	e := start(t, oneService+"    retry_body_max: 1KB\n    timeouts: { idle: 300ms, first_byte: 5s }\n")
	b := serve(t, func(w http.ResponseWriter, r *http.Request) { io.Copy(io.Discard, r.Body) })
	e.worker("a", svc("tts", b, 1, ""))
	for _, n := range []int{100, 100000} {
		c, err := net.Dial("tcp", e.gw.PublicAddr)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(c, "POST / HTTP/1.1\r\nHost: tts.test\r\nContent-Length: %d\r\n\r\nabc", n)
		c.SetReadDeadline(time.Now().Add(3 * time.Second))
		out, err := io.ReadAll(c)
		if err != nil || !strings.Contains(string(out), "body_read_failed") {
			t.Fatalf("%d: %q %v", n, out, err)
		}
		c.Close()
		e.waitFor("trả slot", func() bool { return e.inFlight("a", "tts") == 0 })
	}
	e.get("tts.test", "/").want(t, 200, "")
}

func TestClientCancelFreesSlot(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	gone := make(chan struct{}, 1)
	b := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hang" {
			io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			gone <- struct{}{}
		}
	})
	e.worker("a", svc("tts", b, 1, ""))
	ctx, cancel := context.WithCancel(context.Background())
	go do(e.req("POST", "tts.test", "/hang", strings.NewReader("abc")).WithContext(ctx))
	e.waitFor("đang chạy", func() bool { return b.now.Load() == 1 })
	cancel()
	select {
	case <-gone:
	case <-time.After(3 * time.Second):
		t.Fatal("service không biết client đã bỏ đi")
	}
	e.get("tts.test", "/").want(t, 200, "")
}

func TestUpstreamTimeoutAndTruncation(t *testing.T) {
	t.Parallel()
	e := start(t, oneService+"    timeouts: { first_byte: 300ms }\n    retry: true\n")
	b := serve(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/slow":
			time.Sleep(time.Second)
		case "/cut":
			w.Header().Set("Content-Length", "100")
			io.WriteString(w, "nửa chừng")
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
	})
	e.worker("a", svc("tts", b, 5, ""))
	e.get("tts.test", "/slow").want(t, 504, "upstream_timeout")
	if b.hits.Load() != 1 {
		t.Fatal("hết giờ thì không được gửi lại")
	}
	if r := e.get("tts.test", "/cut"); r.err == nil {
		t.Fatalf("response bị cắt mà client không biết: %+v", r)
	}
}

func TestDrainLosesNothing(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	a, b := serve(t, text("a", 20*time.Millisecond)), serve(t, text("b", 20*time.Millisecond))
	wa := e.worker("a", svc("tts", a, 4, ""))
	e.worker("b", svc("tts", b, 4, ""))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var total, bad atomic.Int64
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				total.Add(1)
				if r := do(e.req("POST", "tts.test", "/", strings.NewReader("x"))); r.status != 200 {
					bad.Add(1)
				}
			}
		}()
	}
	time.Sleep(300 * time.Millisecond)
	wa.stop()
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()
	if bad.Load() != 0 || a.hits.Load() == 0 {
		t.Fatalf("%d/%d request lỗi khi agent dừng, a nhận %d", bad.Load(), total.Load(), a.hits.Load())
	}
}

func TestReload(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	b := serve(t, text("ok", 0))
	w := e.worker("a", svc("tts", b, 1, ""))
	w.write(e, e.gw.AgentAddr, svc("tts", b, 7, ""))
	if err := w.Reload(); err != nil {
		t.Fatal(err)
	}
	e.waitFor("cap mới", func() bool { return e.status().Workers[0].Services["tts"].Cap == 7 })
	e.write("services:\n  tts:\n    routes: [moi.test]\n")
	if err := e.gw.Reload(); err != nil {
		t.Fatal(err)
	}
	e.get("moi.test", "/").want(t, 200, "")
	e.get("tts.test", "/").want(t, 404, "no_route")
	e.write("services:\n  tts:\n    routs: [x.test]\n")
	if e.gw.Reload() == nil {
		t.Fatal("config lỗi phải bị từ chối")
	}
	e.get("moi.test", "/").want(t, 200, "")
}

func TestJoinAndRevoke(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	b := serve(t, text("ok", 0))
	w := e.worker("a", svc("tts", b, 1, ""))
	e.get("tts.test", "/").want(t, 200, "")

	join := func(code, dir string) error {
		_, err := agent.Join(context.Background(), agent.JoinOptions{Code: code, Config: filepath.Join(dir, "agent.yaml"), Service: "tts", To: "localhost:1", Cap: 1})
		return err
	}
	code, dir := e.code("b", e.gw.AgentAddr, time.Minute, "tts"), t.TempDir()
	if err := join(code, dir); err != nil {
		t.Fatal(err)
	}
	if err := join(code, dir); err != nil {
		t.Fatal("chạy lại lệnh join trên cùng máy phải được:", err)
	}
	if err := join(code, t.TempDir()); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatal("mã đã dùng phải bị từ chối ở máy khác:", err)
	}
	if err := join(e.code("c", e.gw.AgentAddr, -time.Second, "tts"), t.TempDir()); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatal("mã hết hạn phải bị từ chối:", err)
	}
	if err := join(code[:len(code)-9], t.TempDir()); err == nil {
		t.Fatal("mã dán thiếu phải bị từ chối")
	}

	config.UpdateAgents(filepath.Join(e.dir, "agents.yaml"), func(a config.Agents) error { delete(a, "a"); return nil })
	e.waitFor("bị ngắt sau khi thu hồi", func() bool { return len(e.status().Workers) == 0 && !w.Connected() })
}

func TestNotAllowed(t *testing.T) {
	t.Parallel()
	e := start(t, "services:\n  tts:\n    routes: [tts.test]\n    queue: { no_worker_timeout: 100ms }\n  x:\n    routes: [x.test]\n    queue: { no_worker_timeout: 100ms }\n")
	b := serve(t, text("ok", 0))
	w := e.worker("a", svc("tts", b, 1, ""))
	w.write(e, e.gw.AgentAddr, svc("tts", b, 1, "")+fmt.Sprintf("  x:\n    to: %s\n    cap: 1\n", b.URL))
	w.Reload()
	time.Sleep(300 * time.Millisecond)
	e.get("x.test", "/").want(t, 503, "no_worker") // không chiếm được service ngoài quyền
	e.get("tts.test", "/").want(t, 200, "")
}

// Hai tiến trình dùng chung token không được đá nhau ra.
func TestDuplicateAgent(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	b := serve(t, text("ok", 0))
	w := e.worker("a", svc("tts", b, 1, ""))
	session := e.status().Workers[0].Session
	dup, err := agent.New(w.path, e.log)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	dup.Run(ctx)
	if s := e.status().Workers; len(s) != 1 || s[0].Session != session {
		t.Fatalf("phiên cũ bị thay: %+v", s)
	}
}

func TestHealth(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	var up atomic.Bool
	up.Store(true)
	h := http.NewServeMux()
	h.HandleFunc("/up", func(w http.ResponseWriter, r *http.Request) {
		if !up.Load() {
			w.WriteHeader(500)
		}
	})
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	srv := &http.Server{Handler: h}
	go srv.Serve(ln)
	defer srv.Close()
	e.worker("a", "services:\n  tts:\n    to: "+ln.Addr().String()+"\n    cap: 1\n    health: { path: /up, interval: 50ms, fails: 2 }\n")
	ready := func() bool { return e.status().Workers[0].Services["tts"].Ready }
	up.Store(false)
	e.waitFor("bị rút", func() bool { return !ready() })
	up.Store(true)
	e.waitFor("nhận việc lại", ready)
}

func TestRPS(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	b := serve(t, text("ok", 0))
	e.worker("a", svc("tts", b, 50, "    rps: 10\n"))
	start := time.Now()
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() { defer wg.Done(); e.get("tts.test", "/").want(t, 200, "") }()
	}
	wg.Wait()
	if d := time.Since(start); d < 800*time.Millisecond || d > 2*time.Second {
		t.Fatalf("20 request ở 10 rps (dồn sẵn 10) mất %s, muốn khoảng 1 giây", d)
	}
}

func TestMetrics(t *testing.T) {
	t.Parallel()
	e := start(t, oneService)
	b := serve(t, text("ok", 0))
	e.worker("a", svc("tts", b, 3, ""))
	e.get("tts.test", "/")
	e.waitFor("có số liệu", func() bool {
		resp, err := http.Get("http://" + e.gw.AdminAddr + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return strings.Contains(string(out), `portpool_requests_total{service="tts",code="200"} 1`) &&
			strings.Contains(string(out), `portpool_cap{agent="a",service="tts"} 3`)
	})
}
