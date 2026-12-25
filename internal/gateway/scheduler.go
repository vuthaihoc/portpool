package gateway

import (
	"context"
	"math"
	"sort"
	"sync"
	"time"

	"portpool/internal/config"
	"portpool/internal/protocol"
)

// limitCount là một giới hạn chung của agent, ví dụ "gpu".
type limitCount struct{ max, used int }

// slotState là trạng thái một service trên một worker.
type slotState struct {
	cap, used int
	active    bool // được chấp nhận và health check đang đạt
	limit     *limitCount
	limitName string
	host      string
	rps       float64
	tokens    float64
	refilled  time.Time
	penalty   time.Time // tạm bỏ qua tới thời điểm này
}

func (s *slotState) refill(now time.Time) {
	burst := math.Max(1, s.rps)
	s.tokens = math.Min(burst, s.tokens+s.rps*now.Sub(s.refilled).Seconds())
	s.refilled = now
}

// free cho biết còn nhận được request không, và mức tải hiện tại.
func (s *slotState) free(now time.Time) (load float64, ok bool) {
	if !s.active || s.used >= s.cap || now.Before(s.penalty) {
		return 0, false
	}
	load = float64(s.used) / float64(s.cap)
	if s.limit != nil {
		if s.limit.used >= s.limit.max {
			return 0, false
		}
		load = math.Max(load, float64(s.limit.used)/float64(s.limit.max))
	}
	if s.rps > 0 {
		if s.refill(now); s.tokens < 1 {
			return 0, false
		}
	}
	return load, true
}

// worker là phần của một phiên mà bộ chọn worker cần biết.
type worker struct {
	sess     *session
	services map[string]*slotState
	limits   map[string]*limitCount
	draining bool
	suspect  bool // chưa trả lời ping
	lastUsed uint64
}

// available loại cả phiên vừa đóng mà chưa kịp gỡ khỏi danh sách.
func (w *worker) available() bool {
	return !w.draining && !w.suspect && !w.sess.conn.IsClosed()
}

// lease là một slot đang giữ.
type lease struct {
	sch   *scheduler
	w     *worker
	slot  *slotState
	limit *limitCount
	host  string // header Host agent yêu cầu, rỗng là giữ của client
	once  sync.Once
}

func (l *lease) release() {
	l.once.Do(func() {
		l.sch.mu.Lock()
		defer l.sch.mu.Unlock()
		l.slot.used--
		if l.limit != nil {
			l.limit.used--
		}
		l.sch.dispatch(time.Now())
	})
}

// penalize tạm không giao service này cho worker vừa từ chối.
func (l *lease) penalize(d time.Duration) {
	l.sch.mu.Lock()
	defer l.sch.mu.Unlock()
	l.slot.penalty = time.Now().Add(d)
}

// ticket theo một request qua các lần giao lại: giữ thứ tự và tổng thời gian đã chờ.
type ticket struct {
	seq    uint64
	waited time.Duration
}

type waiter struct {
	seq      uint64
	svc      *config.Service
	deadline time.Time
	noWorker time.Time // từ lúc nào không có worker sẵn sàng
	got      chan result
}

type result struct {
	lease *lease
	err   error
}

type scheduler struct {
	mu      sync.Mutex
	workers map[*worker]struct{}
	waiters []*waiter // theo seq tăng dần
	seq     uint64
	used    uint64
	stop    chan struct{}
}

func newScheduler() *scheduler {
	s := &scheduler{workers: map[*worker]struct{}{}, stop: make(chan struct{})}
	go s.loop()
	return s
}

// loop xử lý những gì chỉ phụ thuộc thời gian: hết hạn chờ, rps, penalty.
func (s *scheduler) loop() {
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case now := <-t.C:
			s.mu.Lock()
			if len(s.waiters) > 0 {
				s.dispatch(now)
				s.expire(now)
			}
			s.mu.Unlock()
		}
	}
}

func (s *scheduler) add(w *worker) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workers[w] = struct{}{}
	s.dispatch(time.Now())
}

func (s *scheduler) remove(w *worker) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.workers, w)
}

func (s *scheduler) setSuspect(w *worker, v bool) (changed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if w.suspect == v {
		return false
	}
	w.suspect = v
	s.dispatch(time.Now())
	return true
}

func (s *scheduler) setDraining(w *worker) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w.draining = true
}

// update áp khai báo mới, giữ nguyên số đếm của request đang chạy.
func (s *scheduler) update(w *worker, limits map[string]int, decl map[string]protocol.ServiceDecl, res map[string]protocol.ServiceResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for name, l := range w.limits {
		if _, ok := limits[name]; !ok && l.used == 0 {
			delete(w.limits, name)
		}
	}
	for name, max := range limits {
		if l := w.limits[name]; l != nil {
			l.max = max
		} else {
			w.limits[name] = &limitCount{max: max}
		}
	}
	for name, st := range w.services {
		if !res[name].Accepted {
			st.active = false
			if st.used == 0 {
				delete(w.services, name)
			}
		}
	}
	for name, r := range res {
		if !r.Accepted {
			continue
		}
		d := decl[name]
		st := w.services[name]
		if st == nil {
			st = &slotState{refilled: now, tokens: math.Max(1, d.RPS)}
			w.services[name] = st
		}
		if d.Ready && !st.active {
			st.penalty = time.Time{}
		}
		st.cap, st.active, st.host, st.rps = d.Cap, d.Ready, d.Host, d.RPS
		st.limitName, st.limit = d.Limit, nil
		if d.Limit != "" {
			st.limit = w.limits[d.Limit]
		}
	}
	s.dispatch(now)
}

// pick chọn worker nhẹ tải nhất cho service.
func (s *scheduler) pick(service string, now time.Time) *lease {
	var best *worker
	var bestLoad float64
	for w := range s.workers {
		if !w.available() {
			continue
		}
		st := w.services[service]
		if st == nil {
			continue
		}
		load, ok := st.free(now)
		if !ok {
			continue
		}
		if best == nil || load < bestLoad || (load == bestLoad && w.lastUsed < best.lastUsed) {
			best, bestLoad = w, load
		}
	}
	if best == nil {
		return nil
	}
	st := best.services[service]
	st.used++
	if st.limit != nil {
		st.limit.used++
	}
	if st.rps > 0 {
		st.tokens--
	}
	s.used++
	best.lastUsed = s.used
	return &lease{sch: s, w: best, slot: st, limit: st.limit, host: st.host}
}

func (s *scheduler) anyReady(service string) bool {
	for w := range s.workers {
		if st := w.services[service]; st != nil && st.active && w.available() {
			return true
		}
	}
	return false
}

// dispatch giao việc cho các request đang chờ, chờ lâu nhất trước. Phải giữ mu.
func (s *scheduler) dispatch(now time.Time) {
	var blocked map[string]bool
	keep := s.waiters[:0]
	for _, w := range s.waiters {
		if !blocked[w.svc.Name] {
			if l := s.pick(w.svc.Name, now); l != nil {
				w.got <- result{lease: l}
				continue
			}
			if blocked == nil {
				blocked = map[string]bool{}
			}
			blocked[w.svc.Name] = true
		}
		keep = append(keep, w)
	}
	clear(s.waiters[len(keep):])
	s.waiters = keep
}

func (s *scheduler) expire(now time.Time) {
	ready := map[string]bool{}
	keep := s.waiters[:0]
	for _, w := range s.waiters {
		r, seen := ready[w.svc.Name]
		if !seen {
			r = s.anyReady(w.svc.Name)
			ready[w.svc.Name] = r
		}
		if r {
			w.noWorker = time.Time{}
		} else if w.noWorker.IsZero() {
			w.noWorker = now
		}
		switch {
		case !r && now.Sub(w.noWorker) >= w.svc.NoWorkerTimeout:
			w.got <- result{err: errNoWorker}
		case !now.Before(w.deadline):
			if r {
				w.got <- result{err: errQueueTimeout}
			} else {
				w.got <- result{err: errNoWorker}
			}
		default:
			keep = append(keep, w)
			continue
		}
	}
	clear(s.waiters[len(keep):])
	s.waiters = keep
}

// acquire xin một slot, chờ trong hàng đợi nếu cần.
func (s *scheduler) acquire(ctx context.Context, svc *config.Service, t *ticket) (*lease, error) {
	start := time.Now()
	defer func() { t.waited += time.Since(start) }()
	retry := t.seq != 0

	s.mu.Lock()
	if !retry {
		s.seq++
		t.seq = s.seq
	}
	w := &waiter{seq: t.seq, svc: svc, deadline: start.Add(svc.QueueTimeout - t.waited), got: make(chan result, 1)}
	i := sort.Search(len(s.waiters), func(i int) bool { return s.waiters[i].seq > w.seq })
	s.waiters = append(s.waiters, nil)
	copy(s.waiters[i+1:], s.waiters[i:])
	s.waiters[i] = w
	s.dispatch(start)
	if len(w.got) == 0 && !retry {
		n := 0
		for _, o := range s.waiters {
			if o.svc.Name == svc.Name {
				n++
			}
		}
		if n > svc.QueueMax {
			err := errQueueFull
			if !s.anyReady(svc.Name) {
				err = errNoWorker
			}
			s.drop(w)
			s.mu.Unlock()
			return nil, err
		}
	}
	s.mu.Unlock()

	select {
	case r := <-w.got:
		return r.lease, r.err
	case <-ctx.Done():
		s.mu.Lock()
		s.drop(w)
		s.mu.Unlock()
		select {
		case r := <-w.got: // vừa được giao đúng lúc client bỏ đi
			if r.lease != nil {
				r.lease.release()
			}
		default:
		}
		return nil, ctx.Err()
	}
}

func (s *scheduler) drop(w *waiter) {
	for i, o := range s.waiters {
		if o == w {
			s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
			return
		}
	}
}

// ServiceStatus, WorkerStatus và Status dùng cho /status và /metrics.
type ServiceStatus struct {
	Cap      int     `json:"cap"`
	InFlight int     `json:"in_flight"`
	Ready    bool    `json:"ready"`
	RPS      float64 `json:"rps,omitempty"`
	Limit    string  `json:"limit,omitempty"`
}

type LimitStatus struct {
	Max  int `json:"max"`
	Used int `json:"used"`
}

type WorkerStatus struct {
	Agent     string                   `json:"agent"`
	Session   string                   `json:"session"`
	Version   string                   `json:"version"`
	Remote    string                   `json:"remote"`
	Connected time.Time                `json:"connected"`
	State     string                   `json:"state"` // ok, suspect, draining
	Services  map[string]ServiceStatus `json:"services"`
	Limits    map[string]LimitStatus   `json:"limits,omitempty"`
}

type Status struct {
	Version string         `json:"version"`
	Workers []WorkerStatus `json:"workers"`
	Queues  map[string]int `json:"queues"`
}

func (s *scheduler) status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := Status{Version: protocol.Version, Workers: []WorkerStatus{}, Queues: map[string]int{}}
	for w := range s.workers {
		ws := WorkerStatus{
			Agent: w.sess.agent, Session: w.sess.id, Version: w.sess.version, Remote: w.sess.remote,
			Connected: w.sess.since, State: "ok",
			Services: map[string]ServiceStatus{}, Limits: map[string]LimitStatus{},
		}
		if w.suspect {
			ws.State = "suspect"
		}
		if w.draining {
			ws.State = "draining"
		}
		for n, st := range w.services {
			ws.Services[n] = ServiceStatus{st.cap, st.used, st.active, st.rps, st.limitName}
		}
		for n, l := range w.limits {
			ws.Limits[n] = LimitStatus{l.max, l.used}
		}
		out.Workers = append(out.Workers, ws)
	}
	sort.Slice(out.Workers, func(i, j int) bool { return out.Workers[i].Agent < out.Workers[j].Agent })
	for _, w := range s.waiters {
		out.Queues[w.svc.Name]++
	}
	return out
}
