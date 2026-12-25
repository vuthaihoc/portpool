// Package gateway nhận request của client và giao cho các agent đang kết nối.
package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"portpool/internal/config"
	"portpool/internal/protocol"
)

var discardLog = log.New(io.Discard, "", 0)

// Gateway là một tiến trình gateway.
type Gateway struct {
	path    string
	log     *slog.Logger
	cfg     atomic.Pointer[config.Gateway]
	agents  atomic.Pointer[config.Agents]
	sched   *scheduler
	metrics *metrics
	proxy   *httputil.ReverseProxy

	mu       sync.Mutex
	sessions map[string]*session
	regLocks sync.Map

	public, agent, admin             *http.Server
	PublicAddr, AgentAddr, AdminAddr string
	stop                             chan struct{}
}

// New đọc config và chuẩn bị gateway, chưa mở cổng.
func New(path string, log *slog.Logger) (*Gateway, error) {
	cfg, err := config.LoadGateway(path)
	if err != nil {
		return nil, err
	}
	agents, err := config.LoadAgents(cfg.AgentsFile)
	if err != nil {
		return nil, err
	}
	g := &Gateway{path: path, log: log, sched: newScheduler(), metrics: newMetrics(), sessions: map[string]*session{}, stop: make(chan struct{})}
	g.cfg.Store(cfg)
	g.agents.Store(&agents)
	g.proxy = newReverseProxy(g)
	for _, w := range cfg.Warnings {
		log.Warn(w)
	}
	return g, nil
}

// Start mở ba cổng và bắt đầu phục vụ.
func (g *Gateway) Start() error {
	cfg := g.cfg.Load()

	agentMux := http.NewServeMux()
	agentMux.HandleFunc("GET /connect", g.handleConnect)
	agentMux.HandleFunc("POST /join", g.handleJoin)
	adminMux := http.NewServeMux()
	adminMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	adminMux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(g.sched.status())
	})
	adminMux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		var names []string
		for n := range g.cfg.Load().Services {
			names = append(names, n)
		}
		g.metrics.write(w, g.sched.status(), names)
	})

	var lns []net.Listener
	for _, l := range []struct {
		name, addr string
		h          http.Handler
		srv        **http.Server
		bound      *string
	}{
		{"public", cfg.Public, g, &g.public, &g.PublicAddr},
		{"agent", cfg.Agent, agentMux, &g.agent, &g.AgentAddr},
		{"admin", cfg.Admin, adminMux, &g.admin, &g.AdminAddr},
	} {
		ln, err := net.Listen("tcp", l.addr)
		if err != nil {
			for _, o := range lns {
				o.Close()
			}
			return err
		}
		lns = append(lns, ln)
		*l.bound = ln.Addr().String()
		*l.srv = &http.Server{
			Handler: l.h, ErrorLog: discardLog,
			ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 256 << 10,
		}
		g.log.Info("đang nghe", "cổng", l.name, "địa chỉ", *l.bound)
	}
	for i, srv := range []*http.Server{g.public, g.agent, g.admin} {
		go func() {
			if err := srv.Serve(lns[i]); !errors.Is(err, http.ErrServerClosed) {
				g.log.Error("cổng ngừng hoạt động", "err", err)
			}
		}()
	}
	go g.watchAgents()
	return nil
}

// Reload nạp lại gateway.yaml. File lỗi thì giữ config đang chạy.
func (g *Gateway) Reload() error {
	cfg, err := config.LoadGateway(g.path)
	if err != nil {
		return err
	}
	old := g.cfg.Load()
	if cfg.Public != old.Public || cfg.Agent != old.Agent || cfg.Admin != old.Admin ||
		cfg.AgentsFile != old.AgentsFile || cfg.PingInterval != old.PingInterval || cfg.PingTimeout != old.PingTimeout {
		g.log.Warn("listen, agents_file và heartbeat chỉ đổi khi khởi động lại")
		cfg.AgentsFile, cfg.PingInterval, cfg.PingTimeout = old.AgentsFile, old.PingInterval, old.PingTimeout
	}
	for _, w := range cfg.Warnings {
		g.log.Warn(w)
	}
	g.cfg.Store(cfg)
	g.applyAll()
	g.log.Info("đã nạp lại config")
	return nil
}

func (g *Gateway) setAgents(a config.Agents) {
	g.agents.Store(&a)
	g.applyAll()
}

// watchAgents nhận thay đổi do lệnh gen, revoke ghi vào agents.yaml.
func (g *Gateway) watchAgents() {
	stamp := func() (time.Time, int64) {
		st, err := os.Stat(g.cfg.Load().AgentsFile)
		if err != nil {
			return time.Time{}, 0
		}
		return st.ModTime(), st.Size()
	}
	var lastT time.Time // để trống: lần đầu luôn đọc lại, phòng file đổi giữa New và Start
	var lastN int64
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-t.C:
		}
		mt, n := stamp()
		if mt.IsZero() || (mt.Equal(lastT) && n == lastN) {
			continue // file bị xóa thì giữ danh sách cũ
		}
		lastT, lastN = mt, n
		a, err := config.LoadAgents(g.cfg.Load().AgentsFile)
		if err != nil {
			g.log.Error("agents.yaml lỗi, giữ danh sách cũ", "err", err)
			continue
		}
		g.setAgents(a)
	}
}

var errJoinRefused = errors.New("mã tham gia sai, đã dùng hoặc hết hạn")

func (g *Gateway) handleJoin(w http.ResponseWriter, r *http.Request) {
	var in protocol.JoinRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in); err != nil || !protocol.ValidHash(in.TokenHash) {
		http.Error(w, "yêu cầu không hợp lệ", http.StatusBadRequest)
		return
	}
	name, hash := "", protocol.Hash(strings.TrimSpace(in.Code))
	find := func(a config.Agents) *config.AgentEntry {
		for n, e := range a {
			if e.Join != nil && e.Join.CodeHash == hash && time.Now().Before(e.Join.Expires) &&
				(!e.Join.Used || e.TokenHash == in.TokenHash) {
				name = n
				return e
			}
		}
		return nil
	}
	if find(*g.agents.Load()) == nil {
		// gen có thể vừa chạy xong, danh sách trong RAM chưa kịp cập nhật.
		if a, err := config.LoadAgents(g.cfg.Load().AgentsFile); err != nil || find(a) == nil {
			g.log.Warn("từ chối mã tham gia", "remote", remoteFor(r, g.cfg.Load()))
			http.Error(w, errJoinRefused.Error(), http.StatusForbidden)
			return
		}
	}
	var allow []string
	a, err := config.UpdateAgents(g.cfg.Load().AgentsFile, func(a config.Agents) error {
		e := find(a)
		if e == nil {
			return errJoinRefused
		}
		e.TokenHash, e.Join.Used, allow = in.TokenHash, true, e.Allow
		return nil
	})
	if errors.Is(err, errJoinRefused) {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	if err != nil {
		g.log.Error("không ghi được agents.yaml", "err", err)
		http.Error(w, "gateway không lưu được agent, xem log ở gateway", http.StatusInternalServerError)
		return
	}
	g.setAgents(a)
	g.log.Info("agent mới tham gia", "agent", name, "allow", allow)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(protocol.JoinResponse{Agent: name, Allow: allow})
}

// Shutdown làm nốt request đang chạy và đang chờ, rồi báo agent và đóng.
func (g *Gateway) Shutdown() {
	g.log.Info("đang dừng, chờ request chạy xong")
	ctx, cancel := context.WithTimeout(context.Background(), g.cfg.Load().ShutdownTimeout)
	defer cancel()
	if err := g.public.Shutdown(ctx); err != nil {
		g.log.Warn("còn request chưa xong khi hết thời gian chờ")
		g.public.Close()
	}
	close(g.stop)
	g.agent.Close() // không đóng các phiên đã nâng cấp WebSocket
	var wg sync.WaitGroup
	for _, s := range g.allSessions() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.send(&protocol.Message{Type: protocol.TypeGoaway, Reason: "shutdown", RetryAfterMS: 2000}) == nil {
				select { // agent tự đóng sau khi đọc goaway
				case <-s.closed:
				case <-time.After(time.Second):
				}
			}
			s.close()
		}()
	}
	wg.Wait()
	g.admin.Close()
	close(g.sched.stop)
}
