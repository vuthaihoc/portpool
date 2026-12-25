package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"portpool/internal/protocol"
)

func write(t *testing.T, name, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestAgentErrors(t *testing.T) {
	tok := protocol.NewToken("a_b"[:1])
	ok := "gateway: wss://g.test/connect\ntoken: " + tok + "\n"
	for name, c := range map[string]struct{ body, want string }{
		"khóa lạ":               {ok + "services: { a: { to: 'x:1', capp: 1 } }", "capp"},
		"khóa lạ health":        {ok + "services: { a: { to: 'x:1', cap: 1, health: { pth: /x } } }", "pth"},
		"thiếu cap":             {ok + "services: { a: { to: 'x:1' } }", "cap"},
		"to có đường dẫn":       {ok + "services: { a: { to: 'http://x:1/api', cap: 1 } }", "đường dẫn"},
		"limit không có":        {ok + "services: { a: { to: 'x:1', cap: 1, limit: gpu } }", "gpu"},
		"tên sai":               {ok + "services: { A_b: { to: 'x:1', cap: 1 } }", "tên"},
		"ws không mã hóa":       {strings.Replace(ok, "wss", "ws", 1) + "services: { a: { to: 'x:1', cap: 1 } }", "insecure"},
		"thiếu biến":            {"gateway: wss://g.test/connect\ntoken: ${KHONG_CO_BIEN_NAY}\nservices: { a: { to: 'x:1', cap: 1 } }", "KHONG_CO_BIEN_NAY"},
		"token sai":             {"gateway: wss://g.test/connect\ntoken: abc\nservices: { a: { to: 'x:1', cap: 1 } }", "token"},
		"không có service":      {ok, "service"},
		"sai đơn vị":            {ok + "shutdown_timeout: 30\nservices: { a: { to: 'x:1', cap: 1 } }", "thời gian"},
		"thiếu token":           {"gateway: wss://g.test/connect\nservices: { a: { to: 'x:1', cap: 1 } }", "token"},
		"gateway sai đường dẫn": {strings.Replace(ok, "/connect", "/", 1) + "services: { a: { to: 'x:1', cap: 1 } }", "/connect"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadAgent(write(t, "agent.yaml", c.body))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("muốn lỗi chứa %q, nhận %v", c.want, err)
			}
		})
	}
}

func TestAgentEnv(t *testing.T) {
	t.Setenv("PP_TOKEN", protocol.NewToken("worker1"))
	t.Setenv("PP_CAP", "12")
	a, err := LoadAgent(write(t, "agent.yaml", `
gateway: wss://g.test/connect
token: ${PP_TOKEN}
limits: { gpu: 2 }
services:
  tts: { to: "${PP_TO:-http://[::1]:8000}", cap: "${PP_CAP}", limit: gpu, health: /up } # ${KHONG_DUNG}
`))
	if err != nil {
		t.Fatal(err)
	}
	s := a.Services["tts"]
	if s.Cap != 12 || s.Addr != "[::1]:8000" || s.Health.Path != "/up" || s.Health.Interval != 10*time.Second || len(a.Warnings) != 1 {
		t.Fatalf("%+v %v", s, a.Warnings)
	}
}

func TestGatewayErrors(t *testing.T) {
	for name, c := range map[string]struct{ body, want string }{
		"trùng route":    {"services: { a: { routes: [x.test/a] }, b: { routes: [X.test/a] } }", "hai lần"},
		"route có https": {"services: { a: { routes: ['https://x.test'] } }", "domain"},
		"route wildcard": {"services: { a: { routes: ['*.x.test'] } }", "domain"},
		"route có ..":    {"services: { a: { routes: [x.test/a/../b] } }", "đoạn"},
		"route / cuối":   {"services: { a: { routes: [x.test/a/] } }", "kết thúc"},
		"thiếu routes":   {"services: { a: { retry: true } }", "routes"},
		"khóa lạ":        {"services: { a: { routes: [x.test], retri: true } }", "retri"},
		"heartbeat ngắn": {"heartbeat: { interval: 5s, timeout: 6s }\nservices: { a: { routes: [x.test] } }", "gấp đôi"},
		"proxy sai":      {"trusted_proxies: [abc]\nservices: { a: { routes: [x.test] } }", "trusted_proxies"},
		"dung lượng sai": {"services: { a: { routes: [x.test], max_body: 10 } }", "dung lượng"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadGateway(write(t, "gateway.yaml", c.body))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("muốn lỗi chứa %q, nhận %v", c.want, err)
			}
		})
	}
}

func TestGatewayDefaults(t *testing.T) {
	g, err := LoadGateway(write(t, "gateway.yaml", `
defaults: { queue: { max: 5 }, retry: true, max_body: 2MB }
services:
  a: { routes: [x.test, x.test/a], queue: { timeout: 1s }, retry: false }
  b: { routes: [x.test/b], queue: { max: 0 } }
`))
	if err != nil {
		t.Fatal(err)
	}
	a, b := g.Services["a"], g.Services["b"]
	if a.QueueMax != 5 || a.QueueTimeout != time.Second || a.Retry || a.MaxBody != 2<<20 || !a.StripPath || a.FirstByte != 75*time.Second {
		t.Fatalf("a: %+v", a)
	}
	if b.QueueMax != 0 || !b.Retry || b.QueueTimeout != 20*time.Second {
		t.Fatalf("b: %+v", b)
	}
	if len(g.Routes["x.test"]) != 3 || g.PingInterval != 5*time.Second {
		t.Fatalf("%+v", g)
	}
}
