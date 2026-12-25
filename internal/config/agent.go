package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"portpool/internal/protocol"
)

// Health là cách kiểm tra service local. Path rỗng nghĩa là chỉ thử mở TCP.
type Health struct {
	Path     string
	Interval time.Duration
	Timeout  time.Duration
	Fails    int
}

type rawHealth struct {
	Path     string    `yaml:"path"`
	Interval *Duration `yaml:"interval"`
	Timeout  *Duration `yaml:"timeout"`
	Fails    *int      `yaml:"fails"`
}

// UnmarshalYAML nhận cả dạng ngắn "health: /up".
func (h *rawHealth) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		h.Path = n.Value
		return nil
	}
	for i := 0; i+1 < len(n.Content); i += 2 { // Node.Decode không báo khóa lạ
		switch k := n.Content[i]; k.Value {
		case "path", "interval", "timeout", "fails":
		default:
			return fmt.Errorf("dòng %d: khóa lạ %q trong health", k.Line, k.Value)
		}
	}
	type plain rawHealth
	return n.Decode((*plain)(h))
}

// AgentService là một service local sau khi đã kiểm tra.
type AgentService struct {
	Name          string
	Addr          string // host:port
	TLS           bool
	TLSSkipVerify bool
	Cap           int
	RPS           float64
	Limit         string
	Host          string
	Health        Health
}

type rawAgentService struct {
	To            string     `yaml:"to"`
	Cap           int        `yaml:"cap"`
	RPS           float64    `yaml:"rps"`
	Limit         string     `yaml:"limit"`
	Host          string     `yaml:"host"`
	TLSSkipVerify bool       `yaml:"tls_skip_verify"`
	Health        *rawHealth `yaml:"health"`
}

// Agent là nội dung agent.yaml.
type Agent struct {
	Gateway         string
	Token           string
	Insecure        bool
	ShutdownTimeout time.Duration
	LogLevel        string
	Limits          map[string]int
	Services        map[string]AgentService
	Warnings        []string
}

type rawAgent struct {
	Gateway         string                      `yaml:"gateway"`
	Token           string                      `yaml:"token"`
	TokenFile       string                      `yaml:"token_file"`
	Insecure        bool                        `yaml:"insecure"`
	ShutdownTimeout *Duration                   `yaml:"shutdown_timeout"`
	LogLevel        string                      `yaml:"log_level"`
	Limits          map[string]int              `yaml:"limits"`
	Services        map[string]*rawAgentService `yaml:"services"`
}

// LoadAgent đọc và kiểm tra agent.yaml.
func LoadAgent(path string) (*Agent, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var raw rawAgent
	if err := decode(data, &raw); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	a, err := raw.build(filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return a, nil
}

// ParseTo đọc địa chỉ local, cho phép bỏ "http://".
func ParseTo(s string) (addr string, tls bool, err error) {
	if !strings.Contains(s, "://") {
		s = "http://" + s
	}
	u, err := url.Parse(s)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return "", false, fmt.Errorf("to %q phải có dạng http://host:port", s)
	}
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.User != nil {
		return "", false, fmt.Errorf("to %q chỉ gồm host và port, không có đường dẫn", s)
	}
	port := u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[u.Scheme]
	}
	host := u.Hostname()
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return host + ":" + port, u.Scheme == "https", nil
}

func (r *rawAgent) build(dir string) (*Agent, error) {
	a := &Agent{
		Gateway: r.Gateway, Insecure: r.Insecure, LogLevel: r.LogLevel,
		ShutdownTimeout: orDur(r.ShutdownTimeout, 30*time.Second),
		Limits:          r.Limits, Services: map[string]AgentService{},
	}
	if r.Gateway == "" {
		return nil, errors.New("thiếu gateway")
	}
	if err := CheckGatewayURL(r.Gateway, r.Insecure); err != nil {
		return nil, err
	}
	if err := checkLogLevel(&a.LogLevel); err != nil {
		return nil, err
	}
	if (r.Token == "") == (r.TokenFile == "") {
		return nil, errors.New("phải có đúng một trong hai: token hoặc token_file")
	}
	a.Token = r.Token
	if r.TokenFile != "" {
		p := r.TokenFile
		if !filepath.IsAbs(p) {
			p = filepath.Join(dir, p)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("token_file: %w", err)
		}
		a.Token = strings.TrimSpace(string(b))
	}
	if _, ok := protocol.TokenAgent(a.Token); !ok {
		return nil, errors.New("token sai định dạng, phải có dạng pp_<tên>_<bí mật>")
	}
	for name, v := range r.Limits {
		if !protocol.ValidName(name) {
			return nil, fmt.Errorf("limits: tên %q không hợp lệ", name)
		}
		if v < 1 {
			return nil, fmt.Errorf("limits.%s phải từ 1", name)
		}
	}
	if len(r.Services) == 0 {
		return nil, errors.New("cần ít nhất một service")
	}
	for name, s := range r.Services {
		svc, err := s.build(name, r.Limits)
		if err != nil {
			return nil, fmt.Errorf("services.%s: %w", name, err)
		}
		if l, ok := r.Limits[svc.Limit]; ok && svc.Cap > l {
			a.Warnings = append(a.Warnings, fmt.Sprintf("services.%s: cap %d lớn hơn limit %s (%d)", name, svc.Cap, svc.Limit, l))
		}
		a.Services[name] = svc
	}
	return a, nil
}

func (s *rawAgentService) build(name string, limits map[string]int) (AgentService, error) {
	var out AgentService
	if !protocol.ValidName(name) {
		return out, errors.New("tên không hợp lệ, chỉ dùng a-z, 0-9, - và tối đa 32 ký tự")
	}
	if s == nil || s.To == "" {
		return out, errors.New("thiếu to")
	}
	addr, tls, err := ParseTo(s.To)
	if err != nil {
		return out, err
	}
	if s.Cap < 1 {
		return out, errors.New("cap bắt buộc và phải từ 1")
	}
	if s.RPS < 0 {
		return out, errors.New("rps không được âm")
	}
	if _, ok := limits[s.Limit]; s.Limit != "" && !ok {
		return out, fmt.Errorf("limit %q không có trong limits", s.Limit)
	}
	if strings.ContainsAny(s.Host, " \t\r\n/") {
		return out, fmt.Errorf("host %q không hợp lệ", s.Host)
	}
	out = AgentService{
		Name: name, Addr: addr, TLS: tls, TLSSkipVerify: s.TLSSkipVerify,
		Cap: s.Cap, RPS: s.RPS, Limit: s.Limit, Host: s.Host,
		Health: Health{Interval: 10 * time.Second, Timeout: 3 * time.Second, Fails: 3},
	}
	if h := s.Health; h != nil {
		if h.Path != "" && !strings.HasPrefix(h.Path, "/") {
			return out, errors.New("health phải bắt đầu bằng /")
		}
		out.Health.Path = h.Path
		out.Health.Interval = orDur(h.Interval, out.Health.Interval)
		out.Health.Timeout = orDur(h.Timeout, out.Health.Timeout)
		if h.Fails != nil {
			out.Health.Fails = *h.Fails
		}
		if out.Health.Fails < 1 || out.Health.Interval <= 0 || out.Health.Timeout <= 0 {
			return out, errors.New("health: interval, timeout, fails phải lớn hơn 0")
		}
	}
	return out, nil
}
