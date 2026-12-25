package gateway

import (
	"bufio"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/hashicorp/yamux"

	"portpool/internal/config"
	"portpool/internal/protocol"
	"portpool/internal/tunnel"
)

// session là một agent đang kết nối.
type session struct {
	g         *Gateway
	id        string
	agent     string
	instance  string
	version   string
	remote    string
	tokenHash string
	since     time.Time
	conn      *tunnel.Conn
	ctl       *yamux.Stream
	worker    *worker

	wmu     sync.Mutex
	pinging atomic.Bool
	pingID  atomic.Int64
	pongAt  atomic.Int64

	dmu     sync.Mutex // bảo vệ decl và results
	decl    *protocol.Message
	results map[string]protocol.ServiceResult

	closeOnce sync.Once
	closed    chan struct{}
}

func (g *Gateway) handleConnect(w http.ResponseWriter, r *http.Request) {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	hash := protocol.Hash(token)
	name, ok := protocol.TokenAgent(token)
	if !ok || !g.authorized(name, hash) {
		g.log.Warn("từ chối agent: token sai hoặc đã thu hồi", "agent", name, "remote", r.RemoteAddr)
		http.Error(w, "token sai hoặc đã bị thu hồi", http.StatusUnauthorized)
		return
	}
	if !offersProtocol(r) {
		w.Header().Set("Upgrade", "websocket")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUpgradeRequired)
		json.NewEncoder(w).Encode(map[string]any{"supported": []string{protocol.Subprotocol}})
		return
	}
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:    []string{protocol.Subprotocol},
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		return // Accept đã trả lỗi cho client
	}
	conn, err := tunnel.Server(ws)
	if err != nil {
		ws.CloseNow()
		return
	}
	s := &session{
		g: g, id: "s_" + protocol.RandomID(6), agent: name, tokenHash: hash, remote: remoteFor(r, g.cfg.Load()),
		since: time.Now(), conn: conn, closed: make(chan struct{}),
	}
	s.worker = &worker{sess: s, services: map[string]*slotState{}, limits: map[string]*limitCount{}}
	defer s.close()
	s.run()
}

func offersProtocol(r *http.Request) bool {
	for _, v := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, p := range strings.Split(v, ",") {
			if strings.TrimSpace(p) == protocol.Subprotocol {
				return true
			}
		}
	}
	return false
}

func (g *Gateway) authorized(agent, hash string) bool {
	e := (*g.agents.Load())[agent]
	return e != nil && e.TokenHash != "" && subtle.ConstantTimeCompare([]byte(e.TokenHash), []byte(hash)) == 1
}

func (s *session) run() {
	log := s.g.log.With("agent", s.agent, "session", s.id)

	// Kết nối không gửi hello kịp thì bị đóng.
	timer := time.AfterFunc(10*time.Second, func() { s.conn.Close() })
	defer timer.Stop()
	ctl, err := s.conn.AcceptStream()
	if err != nil {
		return
	}
	s.ctl = ctl
	br := bufio.NewReaderSize(ctl, protocol.MaxControlLine)
	hello, err := protocol.ReadMessage(br)
	if err != nil || hello.Type != protocol.TypeHello || hello.InstanceID == "" {
		s.fail(protocol.ErrProtocol, "bản tin đầu tiên phải là hello", 0)
		return
	}
	if !timer.Stop() {
		return
	}
	s.instance, s.version = hello.InstanceID, hello.AgentVersion

	if !s.g.register(s) {
		log.Warn("token đang được một tiến trình khác dùng", "remote", s.remote)
		s.fail(protocol.ErrAgentInUse, s.agent+" đang kết nối từ tiến trình khác", 10*time.Second)
		return
	}
	// Token có thể vừa bị thu hồi trong lúc bắt tay.
	if !s.g.authorized(s.agent, s.tokenHash) {
		s.fail(protocol.ErrRevoked, "token đã bị thu hồi", 0)
		return
	}
	res := s.declare(hello)
	cfg := s.g.cfg.Load()
	err = s.send(&protocol.Message{
		Type: protocol.TypeWelcome, GatewayVersion: protocol.Version, SessionID: s.id, Agent: s.agent,
		PingIntervalMS: cfg.PingInterval.Milliseconds(), PingTimeoutMS: cfg.PingTimeout.Milliseconds(),
		Seq: hello.Seq, Results: res,
	})
	if err != nil {
		return
	}
	s.g.sched.add(s.worker)
	log.Info("agent đã kết nối", "remote", s.remote, "version", s.version, "services", summary(res))
	defer func() { log.Info("agent đã ngắt kết nối") }()
	go s.heartbeat(cfg.PingInterval, cfg.PingTimeout)

	for {
		m, err := protocol.ReadMessage(br)
		if err != nil {
			var syn *json.SyntaxError
			var typ *json.UnmarshalTypeError
			if errors.Is(err, protocol.ErrLineTooLong) || errors.As(err, &syn) || errors.As(err, &typ) {
				s.fail(protocol.ErrProtocol, err.Error(), 0)
			}
			return
		}
		switch m.Type {
		case protocol.TypePong:
			s.pongAt.Store(time.Now().UnixNano())
			if s.g.sched.setSuspect(s.worker, false) {
				log.Info("agent trả lời lại, tiếp tục giao việc")
			}
		case protocol.TypeUpdate:
			res := s.declare(m)
			log.Info("agent cập nhật khai báo", "services", summary(res))
			if s.send(&protocol.Message{Type: protocol.TypeUpdateAck, Seq: m.Seq, Results: res}) != nil {
				return
			}
		case protocol.TypeDrain:
			log.Info("agent sắp dừng, ngừng giao việc")
			s.g.sched.setDraining(s.worker)
			if s.send(&protocol.Message{Type: protocol.TypeDrainAck}) != nil {
				return
			}
		}
	}
}

func summary(res map[string]protocol.ServiceResult) []string {
	var out []string
	for n, r := range res {
		if r.Accepted {
			out = append(out, n)
		} else {
			out = append(out, n+"("+r.Reason+")")
		}
	}
	slices.Sort(out)
	return out
}

// declare lưu khai báo mới của agent và áp vào bộ chọn worker.
func (s *session) declare(m *protocol.Message) map[string]protocol.ServiceResult {
	s.dmu.Lock()
	defer s.dmu.Unlock()
	s.decl = m
	return s.applyLocked()
}

func (s *session) applyLocked() map[string]protocol.ServiceResult {
	entry := (*s.g.agents.Load())[s.agent]
	s.results = evaluate(entry, s.g.cfg.Load(), s.decl)
	limits := map[string]int{}
	for n, v := range s.decl.Limits {
		if protocol.ValidName(n) && v > 0 {
			limits[n] = v
		}
	}
	s.g.sched.update(s.worker, limits, s.decl.Declared, s.results)
	return s.results
}

// reapply chạy khi config hoặc quyền ở gateway thay đổi.
func (s *session) reapply() {
	s.dmu.Lock()
	if s.decl == nil {
		s.dmu.Unlock()
		return
	}
	old := s.results
	res := s.applyLocked()
	seq := s.decl.Seq
	s.dmu.Unlock()
	if !slices.Equal(summary(old), summary(res)) {
		s.send(&protocol.Message{Type: protocol.TypeUpdateAck, Seq: seq, Results: res})
	}
}

func evaluate(e *config.AgentEntry, cfg *config.Gateway, m *protocol.Message) map[string]protocol.ServiceResult {
	out := map[string]protocol.ServiceResult{}
	for name, d := range m.Declared {
		limit, hasLimit := m.Limits[d.Limit]
		reason := ""
		switch {
		case !protocol.ValidName(name) || d.Cap < 1 || d.RPS < 0 ||
			(d.Limit != "" && (!hasLimit || limit < 1 || !protocol.ValidName(d.Limit))) ||
			strings.ContainsFunc(d.Host, func(r rune) bool { return r <= ' ' || r > '~' || r == '/' }):
			reason = protocol.ReasonInvalid
		case e == nil || !e.Allows(name):
			reason = protocol.ReasonNotAllowed
		case cfg.Services[name] == nil:
			reason = protocol.ReasonUnknownService
		}
		out[name] = protocol.ServiceResult{Accepted: reason == "", Reason: reason}
	}
	return out
}

func (s *session) send(m *protocol.Message) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	s.ctl.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return protocol.WriteMessage(s.ctl, m)
}

// fail gửi lỗi, chờ agent đọc xong một chút rồi đóng.
func (s *session) fail(code, msg string, retry time.Duration) {
	if s.send(&protocol.Message{Type: protocol.TypeError, Code: code, Text: msg, RetryAfterMS: retry.Milliseconds()}) == nil {
		s.ctl.Close()
		s.ctl.SetReadDeadline(time.Now().Add(time.Second))
		io.Copy(io.Discard, s.ctl)
	}
	s.close()
}

func (s *session) close() {
	s.closeOnce.Do(func() {
		close(s.closed)
		s.g.unregister(s)
		s.g.sched.remove(s.worker)
		s.conn.Close()
	})
}

// ping không bao giờ chặn, vì đường truyền chết có thể làm Write treo rất lâu.
func (s *session) ping() {
	if !s.pinging.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer s.pinging.Store(false)
		s.send(&protocol.Message{Type: protocol.TypePing, ID: s.pingID.Add(1)})
	}()
}

func (s *session) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-s.closed:
		return false
	}
}

func (s *session) heartbeat(interval, timeout time.Duration) {
	grace := min(2*time.Second, interval/2)
	for {
		sent := time.Now()
		s.ping()
		if !s.sleep(grace) {
			return
		}
		if s.conn.LastRecv().Before(sent) {
			if s.g.sched.setSuspect(s.worker, true) {
				s.g.log.Warn("agent chưa trả lời ping, tạm ngừng giao việc", "agent", s.agent)
			}
		} else {
			s.g.sched.setSuspect(s.worker, false)
		}
		if !s.sleep(interval - grace) {
			return
		}
		if silent := time.Since(s.conn.LastRecv()); silent > timeout {
			s.g.log.Warn("agent im lặng quá lâu, đóng phiên", "agent", s.agent, "silent", silent.Round(time.Second))
			s.close()
			return
		}
	}
}

// alive hỏi thẳng phiên cũ xem còn sống không.
func (s *session) alive(wait time.Duration) bool {
	start := time.Now()
	s.ping()
	for time.Since(start) < wait {
		if s.pongAt.Load() > start.UnixNano() {
			return true
		}
		if !s.sleep(20 * time.Millisecond) {
			return false
		}
	}
	return false
}

// register ghi nhận phiên mới, thay phiên cũ nếu được phép (docs/protocol.md mục 4.7).
func (g *Gateway) register(s *session) bool {
	v, _ := g.regLocks.LoadOrStore(s.agent, new(sync.Mutex))
	lock := v.(*sync.Mutex)
	lock.Lock()
	defer lock.Unlock()

	g.mu.Lock()
	old := g.sessions[s.agent]
	g.mu.Unlock()
	if old != nil {
		if old.instance != s.instance && old.alive(5*time.Second) {
			return false
		}
		old.close()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.sessions[s.agent] = s
	return true
}

func (g *Gateway) unregister(s *session) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sessions[s.agent] == s {
		delete(g.sessions, s.agent)
	}
}

func (g *Gateway) allSessions() []*session {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]*session, 0, len(g.sessions))
	for _, s := range g.sessions {
		out = append(out, s)
	}
	return out
}

// applyAll áp config và quyền mới lên mọi phiên đang mở.
func (g *Gateway) applyAll() {
	for _, s := range g.allSessions() {
		if !g.authorized(s.agent, s.tokenHash) {
			g.log.Info("token bị thu hồi, ngắt agent", "agent", s.agent)
			go s.fail(protocol.ErrRevoked, "token đã bị thu hồi", 0)
			continue
		}
		s.reapply()
	}
}
