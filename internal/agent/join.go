package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"portpool/internal/config"
	"portpool/internal/protocol"
)

// JoinOptions là tham số của lệnh join.
type JoinOptions struct {
	Code     string
	Config   string // đường dẫn agent.yaml sẽ tạo
	Service  string
	To       string
	Cap      int
	RPS      float64
	Health   string
	Insecure bool
	Force    bool
}

type joinService struct {
	To     string  `yaml:"to"`
	Cap    int     `yaml:"cap"`
	RPS    float64 `yaml:"rps,omitempty"`
	Health string  `yaml:"health,omitempty"`
}

type joinConfig struct {
	Gateway   string                 `yaml:"gateway"`
	TokenFile string                 `yaml:"token_file"`
	Insecure  bool                   `yaml:"insecure,omitempty"`
	Services  map[string]joinService `yaml:"services"`
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

// Join đổi mã lấy quyền và ghi agent.yaml, agent.token.
// joined = false nghĩa là máy đã tham gia từ trước và không có gì thay đổi.
func Join(ctx context.Context, o JoinOptions) (joined bool, err error) {
	dir := filepath.Dir(o.Config)
	tokenPath := filepath.Join(dir, "agent.token")
	pending := tokenPath + ".pending"
	if exists(o.Config) && !o.Force {
		if !exists(tokenPath) {
			return false, fmt.Errorf("%s đã có sẵn, thêm --force để ghi đè", o.Config)
		}
		return false, nil
	}

	code, err := protocol.ParseJoinCode(o.Code)
	if err != nil {
		return false, err
	}
	if err := config.CheckGatewayURL(code.URL, o.Insecure); err != nil {
		return false, err
	}
	if !protocol.ValidName(o.Service) {
		return false, errors.New("cần --service với tên hợp lệ")
	}
	addr, tls, err := config.ParseTo(o.To)
	if err != nil {
		return false, err
	}
	if o.Cap < 1 {
		return false, errors.New("cần --cap từ 1")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return false, err
	}

	// Token được lưu trước khi gửi, để chạy lại lệnh vẫn dùng đúng token cũ nếu mất mạng giữa chừng.
	b, _ := os.ReadFile(pending)
	token := strings.TrimSpace(string(b))
	if name, ok := protocol.TokenAgent(token); !ok || name != code.Agent {
		token = protocol.NewToken(code.Agent)
		if err := config.WriteFileAtomic(pending, []byte(token+"\n"), 0o600); err != nil {
			return false, err
		}
	}
	res, err := postJoin(ctx, code.URL, protocol.JoinRequest{
		Code: strings.TrimSpace(o.Code), TokenHash: protocol.Hash(token), AgentVersion: protocol.Version,
	})
	if err != nil {
		return false, err
	}

	scheme := "http://"
	if tls {
		scheme = "https://"
	}
	y, err := yaml.Marshal(joinConfig{
		Gateway: code.URL, TokenFile: "agent.token", Insecure: o.Insecure,
		Services: map[string]joinService{o.Service: {To: scheme + addr, Cap: o.Cap, RPS: o.RPS, Health: o.Health}},
	})
	if err != nil {
		return false, err
	}
	if err := os.Rename(pending, tokenPath); err != nil {
		return false, err
	}
	head := fmt.Sprintf("# Do portpool join tạo cho agent %s. Service được phép: %s\n", res.Agent, strings.Join(res.Allow, ", "))
	return true, config.WriteFileAtomic(o.Config, append([]byte(head), y...), 0o600)
}

func postJoin(ctx context.Context, connectURL string, in protocol.JoinRequest) (*protocol.JoinResponse, error) {
	// ws:// -> http://, wss:// -> https://
	url := "http" + strings.TrimSuffix(strings.TrimPrefix(connectURL, "ws"), "/connect") + "/join"
	body, _ := json.Marshal(in)
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("không gọi được gateway: %w", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode != http.StatusOK {
		msg := strings.TrimSpace(string(raw))
		if len(msg) > 200 || strings.HasPrefix(msg, "<") {
			msg = "địa chỉ này có thể không phải cổng agent của portpool"
		}
		return nil, fmt.Errorf("gateway trả lời %d: %s", resp.StatusCode, msg)
	}
	var out protocol.JoinResponse
	if err := json.Unmarshal(raw, &out); err != nil || out.Agent == "" {
		return nil, errors.New("trả lời của gateway không đúng định dạng")
	}
	return &out, nil
}
