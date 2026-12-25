package config

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"portpool/internal/protocol"
)

type rawQueue struct {
	Max             *int      `yaml:"max"`
	Timeout         *Duration `yaml:"timeout"`
	NoWorkerTimeout *Duration `yaml:"no_worker_timeout"`
}

type rawTimeouts struct {
	FirstByte *Duration `yaml:"first_byte"`
	Idle      *Duration `yaml:"idle"`
}

// policy là các khóa dùng được cả trong defaults lẫn từng service.
type policy struct {
	Queue        rawQueue    `yaml:"queue"`
	Timeouts     rawTimeouts `yaml:"timeouts"`
	MaxBody      *Size       `yaml:"max_body"`
	Retry        *bool       `yaml:"retry"`
	RetryBodyMax *Size       `yaml:"retry_body_max"`
	StripPath    *bool       `yaml:"strip_path"`
}

type rawService struct {
	Routes []string `yaml:"routes"`
	policy `yaml:",inline"`
}

type rawGateway struct {
	Listen struct {
		Public string `yaml:"public"`
		Agent  string `yaml:"agent"`
		Admin  string `yaml:"admin"`
	} `yaml:"listen"`
	AgentURL       string   `yaml:"agent_url"`
	AgentsFile     string   `yaml:"agents_file"`
	TrustedProxies []string `yaml:"trusted_proxies"`
	Heartbeat      struct {
		Interval *Duration `yaml:"interval"`
		Timeout  *Duration `yaml:"timeout"`
	} `yaml:"heartbeat"`
	ShutdownTimeout *Duration              `yaml:"shutdown_timeout"`
	LogLevel        string                 `yaml:"log_level"`
	Defaults        policy                 `yaml:"defaults"`
	Services        map[string]*rawService `yaml:"services"`
}

// Service là chính sách của gateway cho một service.
type Service struct {
	Name            string
	QueueMax        int
	QueueTimeout    time.Duration
	NoWorkerTimeout time.Duration
	FirstByte       time.Duration
	Idle            time.Duration
	MaxBody         int64
	Retry           bool
	RetryBodyMax    int64
	StripPath       bool
}

// Route dẫn một domain và đường dẫn tới một service.
type Route struct {
	Host    string
	Path    string // rỗng, hoặc "/a/b"
	Service *Service
}

// Gateway là nội dung gateway.yaml.
type Gateway struct {
	Public, Agent, Admin string
	AgentURL             string
	AgentsFile           string
	TrustedProxies       []netip.Prefix
	PingInterval         time.Duration
	PingTimeout          time.Duration
	ShutdownTimeout      time.Duration
	LogLevel             string
	Services             map[string]*Service
	Routes               map[string][]Route // theo domain
	Warnings             []string
}

// LoadGateway đọc và kiểm tra gateway.yaml.
func LoadGateway(path string) (*Gateway, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var raw rawGateway
	if err := decode(data, &raw); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	g, err := raw.build(filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return g, nil
}

func (r *rawGateway) build(dir string) (*Gateway, error) {
	g := &Gateway{
		Public: r.Listen.Public, Agent: r.Listen.Agent, Admin: r.Listen.Admin,
		AgentURL: r.AgentURL, AgentsFile: r.AgentsFile, LogLevel: r.LogLevel,
		PingInterval:    orDur(r.Heartbeat.Interval, 5*time.Second),
		PingTimeout:     orDur(r.Heartbeat.Timeout, 15*time.Second),
		ShutdownTimeout: orDur(r.ShutdownTimeout, 30*time.Second),
		Services:        map[string]*Service{}, Routes: map[string][]Route{},
	}
	for _, l := range []struct {
		p         *string
		name, def string
	}{{&g.Public, "public", "127.0.0.1:8080"}, {&g.Agent, "agent", "127.0.0.1:8081"}, {&g.Admin, "admin", "127.0.0.1:9090"}} {
		if *l.p == "" {
			*l.p = l.def
		}
		if _, _, err := net.SplitHostPort(*l.p); err != nil {
			return nil, fmt.Errorf("listen.%s %q phải có dạng địa_chỉ:cổng", l.name, *l.p)
		}
	}
	if h, _, _ := net.SplitHostPort(g.Admin); !isLoopback(h) {
		g.Warnings = append(g.Warnings, "listen.admin không phải loopback và không có xác thực, đừng mở ra ngoài")
	}
	if g.AgentURL != "" {
		if err := CheckGatewayURL(g.AgentURL, true); err != nil {
			return nil, fmt.Errorf("agent_url: %w", err)
		}
	}
	if g.AgentsFile == "" {
		g.AgentsFile = "agents.yaml"
	}
	if !filepath.IsAbs(g.AgentsFile) {
		g.AgentsFile = filepath.Join(dir, g.AgentsFile)
	}
	if err := checkLogLevel(&g.LogLevel); err != nil {
		return nil, err
	}
	if g.PingInterval <= 0 || g.PingTimeout < 2*g.PingInterval {
		return nil, errors.New("heartbeat.timeout phải ít nhất gấp đôi heartbeat.interval")
	}
	for _, s := range r.TrustedProxies {
		p, err := netip.ParsePrefix(s)
		if err != nil {
			ip, err2 := netip.ParseAddr(s)
			if err2 != nil {
				return nil, fmt.Errorf("trusted_proxies: %q không phải IP hoặc dải IP", s)
			}
			p = netip.PrefixFrom(ip, ip.BitLen())
		}
		g.TrustedProxies = append(g.TrustedProxies, p.Masked())
	}
	if len(r.Services) == 0 {
		return nil, errors.New("cần ít nhất một service")
	}
	owner := map[string]string{}
	for name, rs := range r.Services {
		if !protocol.ValidName(name) {
			return nil, fmt.Errorf("services: tên %q không hợp lệ, chỉ dùng a-z, 0-9, - và tối đa 32 ký tự", name)
		}
		if rs == nil || len(rs.Routes) == 0 {
			return nil, fmt.Errorf("services.%s: thiếu routes", name)
		}
		svc, err := rs.resolve(name, r.Defaults)
		if err != nil {
			return nil, fmt.Errorf("services.%s: %w", name, err)
		}
		g.Services[name] = svc
		for _, s := range rs.Routes {
			host, path, err := parseRoute(s)
			if err != nil {
				return nil, fmt.Errorf("services.%s: %w", name, err)
			}
			if o, dup := owner[host+path]; dup {
				return nil, fmt.Errorf("route %q khai báo hai lần, ở %s và %s", host+path, o, name)
			}
			owner[host+path] = name
			g.Routes[host] = append(g.Routes[host], Route{host, path, svc})
		}
	}
	return g, nil
}

func pick[T any](def T, ps ...*T) T {
	for _, p := range ps {
		if p != nil {
			return *p
		}
	}
	return def
}

func (r *rawService) resolve(name string, d policy) (*Service, error) {
	s := &Service{
		Name:            name,
		QueueMax:        pick(100, r.Queue.Max, d.Queue.Max),
		QueueTimeout:    pick(Duration(20*time.Second), r.Queue.Timeout, d.Queue.Timeout).D(),
		NoWorkerTimeout: pick(Duration(3*time.Second), r.Queue.NoWorkerTimeout, d.Queue.NoWorkerTimeout).D(),
		FirstByte:       pick(Duration(75*time.Second), r.Timeouts.FirstByte, d.Timeouts.FirstByte).D(),
		Idle:            pick(Duration(60*time.Second), r.Timeouts.Idle, d.Timeouts.Idle).D(),
		MaxBody:         int64(pick(Size(10<<20), r.MaxBody, d.MaxBody)),
		Retry:           pick(false, r.Retry, d.Retry),
		RetryBodyMax:    int64(pick(Size(1<<20), r.RetryBodyMax, d.RetryBodyMax)),
		StripPath:       pick(true, r.StripPath, d.StripPath),
	}
	if s.QueueMax < 0 {
		return nil, errors.New("queue.max không được âm")
	}
	if s.FirstByte <= 0 || s.Idle <= 0 {
		return nil, errors.New("timeouts phải lớn hơn 0")
	}
	return s, nil
}

var hostRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$`)

func parseRoute(s string) (host, path string, err error) {
	host, rest, hasPath := strings.Cut(s, "/")
	host = strings.ToLower(host)
	if !hostRe.MatchString(host) {
		return "", "", fmt.Errorf("route %q: domain không hợp lệ (không kèm https://, port hay *)", s)
	}
	if !hasPath || rest == "" {
		return host, "", nil
	}
	if strings.ContainsAny(rest, "?#%\\ ") || strings.HasSuffix(rest, "/") {
		return "", "", fmt.Errorf("route %q: đường dẫn không được chứa ?, #, %%, khoảng trắng hoặc kết thúc bằng /", s)
	}
	for _, seg := range strings.Split(rest, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", "", fmt.Errorf("route %q: đường dẫn có đoạn không hợp lệ", s)
		}
	}
	return host, "/" + rest, nil
}
