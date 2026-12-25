// Package protocol định nghĩa các bản tin giữa gateway và agent (docs/protocol.md).
package protocol

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

const (
	Subprotocol = "portpool.v1"

	MaxControlLine = 64 << 10
	MaxOpenLine    = 4 << 10

	TypeHello     = "hello"
	TypeWelcome   = "welcome"
	TypeUpdate    = "update"
	TypeUpdateAck = "update_ack"
	TypePing      = "ping"
	TypePong      = "pong"
	TypeDrain     = "drain"
	TypeDrainAck  = "drain_ack"
	TypeGoaway    = "goaway"
	TypeError     = "error"

	ReasonNotAllowed     = "not_allowed"
	ReasonUnknownService = "unknown_service"
	ReasonInvalid        = "invalid"

	ErrAgentInUse = "agent_in_use"
	ErrRevoked    = "revoked"
	ErrProtocol   = "protocol_error"

	CodeBusy           = "busy"
	CodeNotReady       = "not_ready"
	CodeUnknownService = "unknown_service"
	CodeConnectFailed  = "connect_failed"
)

// Version là phiên bản phần mềm, ghi đè lúc build bằng -ldflags.
var Version = "0.1.0-dev"

var nameRe = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)

// ValidName kiểm tra tên agent, service và limit.
func ValidName(s string) bool { return nameRe.MatchString(s) }

// ServiceDecl là khai báo một service của agent.
type ServiceDecl struct {
	Cap   int     `json:"cap"`
	RPS   float64 `json:"rps,omitempty"`
	Limit string  `json:"limit,omitempty"`
	Host  string  `json:"host,omitempty"`
	Ready bool    `json:"ready"`
}

// ServiceResult là kết quả đăng ký một service.
type ServiceResult struct {
	Accepted bool   `json:"accepted"`
	Reason   string `json:"reason,omitempty"`
}

// Message gộp mọi bản tin trên stream điều khiển, phân biệt bằng Type.
type Message struct {
	Type string `json:"type"`

	// hello, update
	AgentVersion string                 `json:"agent_version,omitempty"`
	InstanceID   string                 `json:"instance_id,omitempty"`
	Seq          int64                  `json:"seq,omitempty"`
	Limits       map[string]int         `json:"limits,omitempty"`
	Declared     map[string]ServiceDecl `json:"-"`

	// welcome, update_ack
	GatewayVersion string                   `json:"gateway_version,omitempty"`
	SessionID      string                   `json:"session_id,omitempty"`
	Agent          string                   `json:"agent,omitempty"`
	PingIntervalMS int64                    `json:"ping_interval_ms,omitempty"`
	PingTimeoutMS  int64                    `json:"ping_timeout_ms,omitempty"`
	Results        map[string]ServiceResult `json:"-"`

	// Services mang Declared hoặc Results tùy loại bản tin.
	Services json.RawMessage `json:"services,omitempty"`

	ID           int64  `json:"id,omitempty"`
	Code         string `json:"code,omitempty"`
	Reason       string `json:"reason,omitempty"`
	Text         string `json:"message,omitempty"`
	RetryAfterMS int64  `json:"retry_after_ms,omitempty"`
}

// Open là dòng mở đầu mỗi stream request.
type Open struct {
	Service   string `json:"service"`
	RequestID string `json:"request_id,omitempty"`
}

// Reply là dòng agent trả trước khi chuyển response.
type Reply struct {
	OK      bool   `json:"ok"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

var ErrLineTooLong = errors.New("bản tin quá dài")

// WriteLine ghi v thành một dòng JSON bằng đúng một lần Write.
func WriteLine(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = w.Write(append(b, '\n'))
	return err
}

// ReadLine đọc một dòng JSON. Bộ đệm của r phải đúng bằng độ dài tối đa cho phép.
func ReadLine(r *bufio.Reader, v any) error {
	line, err := r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return ErrLineTooLong
		}
		if err == io.EOF && len(line) > 0 {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	return json.Unmarshal(bytes.TrimSpace(line), v)
}

// WriteMessage ghi một bản tin điều khiển.
func WriteMessage(w io.Writer, m *Message) error {
	var err error
	switch {
	case m.Declared != nil:
		m.Services, err = json.Marshal(m.Declared)
	case m.Results != nil:
		m.Services, err = json.Marshal(m.Results)
	}
	if err != nil {
		return err
	}
	return WriteLine(w, m)
}

// ReadMessage đọc một bản tin điều khiển.
func ReadMessage(r *bufio.Reader) (*Message, error) {
	m := new(Message)
	if err := ReadLine(r, m); err != nil {
		return nil, err
	}
	var err error
	if len(m.Services) > 0 {
		switch m.Type {
		case TypeHello, TypeUpdate:
			err = json.Unmarshal(m.Services, &m.Declared)
		case TypeWelcome, TypeUpdateAck:
			err = json.Unmarshal(m.Services, &m.Results)
		}
	}
	return m, err
}

// RandomID trả chuỗi ngẫu nhiên n byte dạng base64url.
func RandomID(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// Hash trả "sha256:<hex>" của s.
func Hash(s string) string {
	h := sha256.Sum256([]byte(s))
	return "sha256:" + hex.EncodeToString(h[:])
}

var hashRe = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// ValidHash kiểm tra định dạng do Hash tạo ra.
func ValidHash(s string) bool { return hashRe.MatchString(s) }

// NewToken tạo token cho agent.
func NewToken(agent string) string { return "pp_" + agent + "_" + RandomID(32) }

// TokenAgent lấy tên agent trong token.
func TokenAgent(token string) (string, bool) {
	rest, ok := strings.CutPrefix(token, "pp_")
	if !ok {
		return "", false
	}
	// tên agent không chứa "_", còn phần bí mật thì có thể
	name, secret, ok := strings.Cut(rest, "_")
	return name, ok && ValidName(name) && len(secret) >= 32
}

// JoinCode là nội dung mã tham gia.
type JoinCode struct {
	V      int    `json:"v"`
	URL    string `json:"url"`
	Agent  string `json:"agent"`
	Secret string `json:"secret"`
}

func (c JoinCode) String() string {
	b, _ := json.Marshal(c)
	return "ppj_" + base64.RawURLEncoding.EncodeToString(b)
}

// ParseJoinCode đọc mã do gen tạo ra.
func ParseJoinCode(s string) (JoinCode, error) {
	var c JoinCode
	raw, ok := strings.CutPrefix(strings.TrimSpace(s), "ppj_")
	if !ok {
		return c, errors.New("mã tham gia phải bắt đầu bằng ppj_")
	}
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return c, errors.New("mã tham gia bị hỏng, có thể do dán thiếu ký tự")
	}
	if err := json.Unmarshal(b, &c); err != nil {
		return c, errors.New("mã tham gia bị hỏng, có thể do dán thiếu ký tự")
	}
	if c.V != 1 {
		return c, fmt.Errorf("mã tham gia phiên bản %d chưa được hỗ trợ, hãy nâng cấp agent", c.V)
	}
	if !ValidName(c.Agent) || c.URL == "" || c.Secret == "" {
		return c, errors.New("mã tham gia thiếu thông tin")
	}
	return c, nil
}

// JoinRequest và JoinResponse là thân của POST /join.
type JoinRequest struct {
	Code         string `json:"code"`
	TokenHash    string `json:"token_hash"`
	AgentVersion string `json:"agent_version,omitempty"`
}

type JoinResponse struct {
	Agent string   `json:"agent"`
	Allow []string `json:"allow"`
}
