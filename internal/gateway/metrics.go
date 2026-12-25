package gateway

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"time"
)

type reqKey struct {
	service string
	status  int
}

type metrics struct {
	mu       sync.Mutex
	requests map[reqKey]uint64
	retries  map[string]uint64
	waitSum  map[string]float64
	waitN    map[string]uint64
}

func newMetrics() *metrics {
	return &metrics{requests: map[reqKey]uint64{}, retries: map[string]uint64{}, waitSum: map[string]float64{}, waitN: map[string]uint64{}}
}

func (m *metrics) request(service string, status int, waited time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[reqKey{service, status}]++
	if service != "" {
		m.waitSum[service] += waited.Seconds()
		m.waitN[service]++
	}
}

func (m *metrics) retry(service string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retries[service]++
}

// write in theo định dạng văn bản của Prometheus. Tên agent và service chỉ gồm a-z, 0-9, -.
func (m *metrics) write(w io.Writer, st Status, services []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	head := func(name, typ, help string) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
	}

	head("portpool_requests_total", "counter", "Số request theo service và mã trả về")
	keys := make([]reqKey, 0, len(m.requests))
	for k := range m.requests {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		return keys[i].service < keys[j].service || (keys[i].service == keys[j].service && keys[i].status < keys[j].status)
	})
	for _, k := range keys {
		fmt.Fprintf(w, "portpool_requests_total{service=%q,code=\"%d\"} %d\n", k.service, k.status, m.requests[k])
	}
	sort.Strings(services)
	head("portpool_retries_total", "counter", "Số lần giao lại sang worker khác")
	for _, s := range services {
		fmt.Fprintf(w, "portpool_retries_total{service=%q} %d\n", s, m.retries[s])
	}
	head("portpool_queue_wait_seconds", "summary", "Thời gian chờ slot")
	for _, s := range services {
		fmt.Fprintf(w, "portpool_queue_wait_seconds_sum{service=%q} %g\nportpool_queue_wait_seconds_count{service=%q} %d\n", s, m.waitSum[s], s, m.waitN[s])
	}
	head("portpool_queue_length", "gauge", "Số request đang chờ")
	for _, s := range services {
		fmt.Fprintf(w, "portpool_queue_length{service=%q} %d\n", s, st.Queues[s])
	}
	head("portpool_agent_up", "gauge", "Agent đang kết nối, 0 khi tạm ngừng giao việc")
	for _, a := range st.Workers {
		up := 0
		if a.State == "ok" {
			up = 1
		}
		fmt.Fprintf(w, "portpool_agent_up{agent=%q} %d\n", a.Agent, up)
	}
	for _, g := range []struct {
		name, help string
		val        func(ServiceStatus) int
	}{
		{"portpool_in_flight", "Số request đang chạy", func(s ServiceStatus) int { return s.InFlight }},
		{"portpool_cap", "Số request đồng thời tối đa", func(s ServiceStatus) int { return s.Cap }},
		{"portpool_service_ready", "Health check đang đạt", func(s ServiceStatus) int {
			if s.Ready {
				return 1
			}
			return 0
		}},
	} {
		head(g.name, "gauge", g.help)
		for _, a := range st.Workers {
			names := make([]string, 0, len(a.Services))
			for n := range a.Services {
				names = append(names, n)
			}
			sort.Strings(names)
			for _, n := range names {
				fmt.Fprintf(w, "%s{agent=%q,service=%q} %d\n", g.name, a.Agent, n, g.val(a.Services[n]))
			}
		}
	}
}
