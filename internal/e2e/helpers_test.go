package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"portpool/internal/agent"
	"portpool/internal/config"
	"portpool/internal/gateway"
	"portpool/internal/protocol"
)

type env struct {
	t    *testing.T
	dir  string
	path string
	gw   *gateway.Gateway
	log  *slog.Logger
}

const listen = "listen: { public: '127.0.0.1:0', agent: '127.0.0.1:0', admin: '127.0.0.1:0' }\n"

func start(t *testing.T, services string) *env {
	t.Helper()
	e := &env{t: t, dir: t.TempDir(), log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if testing.Verbose() && os.Getenv("DEBUG") != "" {
		e.log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	e.path = filepath.Join(e.dir, "gateway.yaml")
	e.write(services)
	var err error
	if e.gw, err = gateway.New(e.path, e.log); err != nil {
		t.Fatal(err)
	}
	if err := e.gw.Start(); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	t.Cleanup(func() { once.Do(e.gw.Shutdown) })
	return e
}

func (e *env) write(services string) {
	body := listen + "heartbeat: { interval: 200ms, timeout: 1s }\nshutdown_timeout: 2s\n" + services
	if err := os.WriteFile(e.path, []byte(body), 0o600); err != nil {
		e.t.Fatal(err)
	}
}

// code cấp mã tham gia như lệnh gen.
func (e *env) code(name string, addr string, ttl time.Duration, allow ...string) string {
	e.t.Helper()
	c := protocol.JoinCode{V: 1, URL: "ws://" + addr + "/connect", Agent: name, Secret: protocol.RandomID(32)}.String()
	_, err := config.UpdateAgents(filepath.Join(e.dir, "agents.yaml"), func(a config.Agents) error {
		if a[name] == nil {
			a[name] = &config.AgentEntry{}
		}
		a[name].Allow = allow
		a[name].Join = &config.JoinState{CodeHash: protocol.Hash(c), Expires: time.Now().Add(ttl)}
		return nil
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return c
}

type worker struct {
	*agent.Agent
	path string
	stop func() // dừng như SIGTERM, chờ xong
}

// worker tham gia với services dạng YAML, đi qua addr (mặc định thẳng tới gateway).
func (e *env) worker(name, services string, via ...string) *worker {
	e.t.Helper()
	addr := e.gw.AgentAddr
	if len(via) > 0 {
		addr = via[0]
	}
	var parsed []string
	for _, l := range strings.Split(services, "\n") {
		if strings.HasPrefix(l, "  ") && !strings.HasPrefix(l, "   ") {
			n, _, _ := strings.Cut(strings.TrimSpace(l), ":")
			if n != "gpu" {
				parsed = append(parsed, n)
			}
		}
	}
	path := filepath.Join(e.t.TempDir(), "agent.yaml")
	code := e.code(name, addr, time.Minute, parsed...)
	if _, err := agent.Join(context.Background(), agent.JoinOptions{Code: code, Config: path, Service: parsed[0], To: "127.0.0.1:1", Cap: 1}); err != nil {
		e.t.Fatal(err)
	}
	w := &worker{path: path}
	w.write(e, addr, services)
	a, err := agent.New(path, e.log)
	if err != nil {
		e.t.Fatal(err)
	}
	w.Agent = a
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()
	w.stop = sync.OnceFunc(func() { cancel(); <-done })
	e.t.Cleanup(w.stop)
	e.waitFor("agent "+name+" sẵn sàng", func() bool {
		for _, s := range e.status().Workers {
			if s.Agent == name && s.State == "ok" {
				for _, n := range parsed {
					if !s.Services[n].Ready {
						return false
					}
				}
				return true
			}
		}
		return false
	})
	return w
}

func (w *worker) write(e *env, addr, services string) {
	body := fmt.Sprintf("gateway: ws://%s/connect\ntoken_file: agent.token\nshutdown_timeout: 5s\n%s", addr, services)
	if err := os.WriteFile(w.path, []byte(body), 0o600); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) status() gateway.Status {
	e.t.Helper()
	resp, err := http.Get("http://" + e.gw.AdminAddr + "/status")
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	var s gateway.Status
	json.NewDecoder(resp.Body).Decode(&s)
	return s
}

func (e *env) inFlight(agent, service string) int {
	for _, w := range e.status().Workers {
		if w.Agent == agent {
			return w.Services[service].InFlight
		}
	}
	return -1
}

func (e *env) waitFor(what string, ok func() bool) {
	e.t.Helper()
	for end := time.Now().Add(8 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	e.t.Fatalf("chờ quá lâu: %s", what)
}

func (e *env) req(method, host, path string, body io.Reader) *http.Request {
	r, err := http.NewRequest(method, "http://"+e.gw.PublicAddr+path, body)
	if err != nil {
		e.t.Fatal(err)
	}
	r.Host = host
	return r
}

type reply struct {
	status int
	body   string
	header http.Header
	err    error
}

func do(r *http.Request) reply {
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		return reply{err: err}
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return reply{resp.StatusCode, string(b), resp.Header, err}
}

func (e *env) get(host, path string) reply { return do(e.req("GET", host, path, nil)) }

func (r reply) want(t *testing.T, status int, code string) {
	t.Helper()
	if r.err != nil || r.status != status || r.header.Get("X-Portpool-Error") != code {
		t.Fatalf("muốn %d %q, nhận %d %q body=%q err=%v", status, code, r.status, r.header.Get("X-Portpool-Error"), r.body, r.err)
	}
}

// backend là service local, đếm số request đồng thời cao nhất.
type backend struct {
	*httptest.Server
	hits, now, peak atomic.Int64
}

func serve(t *testing.T, h http.HandlerFunc) *backend {
	b := &backend{}
	b.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("User-Agent") == "portpool-health" {
			return
		}
		b.hits.Add(1)
		n := b.now.Add(1)
		defer b.now.Add(-1)
		for p := b.peak.Load(); n > p && !b.peak.CompareAndSwap(p, n); p = b.peak.Load() {
		}
		h(w, r)
	}))
	t.Cleanup(func() { b.CloseClientConnections(); b.Close() })
	return b
}

func text(s string, d time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(d)
		io.WriteString(w, s)
	}
}

func svc(name string, b *backend, cap int, extra string) string {
	return fmt.Sprintf("services:\n  %s:\n    to: %s\n    cap: %d\n    health: { path: /up, interval: 100ms }\n%s", name, b.URL, cap, extra)
}

// link là đường truyền giữa agent và gateway, có thể đóng băng như khi rút dây mạng.
type link struct {
	addr   string
	frozen atomic.Bool
}

func newLink(t *testing.T, target string) *link {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	l := &link{addr: ln.Addr().String()}
	pipe := func(dst, src net.Conn) {
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			for l.frozen.Load() {
				time.Sleep(5 * time.Millisecond)
			}
			if n > 0 {
				dst.Write(buf[:n])
			}
			if err != nil {
				dst.Close()
				return
			}
		}
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", target)
			if err != nil {
				c.Close()
				continue
			}
			go pipe(up, c)
			go pipe(c, up)
		}
	}()
	return l
}
