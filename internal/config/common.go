// Package config đọc agent.yaml, gateway.yaml và agents.yaml (docs/config.md).
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Duration đọc "20s", "5m".
type Duration time.Duration

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	if err != nil || v < 0 {
		return fmt.Errorf("dòng %d: %q không phải thời gian hợp lệ (ví dụ 20s, 5m)", n.Line, n.Value)
	}
	*d = Duration(v)
	return nil
}

func (d Duration) D() time.Duration { return time.Duration(d) }

// Size đọc "512KB", "10MB".
type Size int64

var sizeRe = regexp.MustCompile(`^(\d+)\s*(B|KB|MB|GB)$`)

func (s *Size) UnmarshalYAML(n *yaml.Node) error {
	m := sizeRe.FindStringSubmatch(n.Value)
	if m == nil {
		return fmt.Errorf("dòng %d: %q không phải dung lượng hợp lệ (ví dụ 512KB, 10MB)", n.Line, n.Value)
	}
	v, err := strconv.ParseInt(m[1], 10, 32)
	if err != nil {
		return fmt.Errorf("dòng %d: %q quá lớn", n.Line, n.Value)
	}
	*s = Size(v << map[string]uint{"B": 0, "KB": 10, "MB": 20, "GB": 30}[m[2]])
	return nil
}

var envRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(:-([^}]*))?\}`)

// expandEnv thay ${VAR} trong các giá trị, không đụng tới khóa và chú thích.
func expandEnv(n *yaml.Node) (changed bool, err error) {
	if n.Kind == yaml.ScalarNode {
		if !envRe.MatchString(n.Value) {
			return false, nil
		}
		var missing []string
		n.Value = envRe.ReplaceAllStringFunc(n.Value, func(s string) string {
			m := envRe.FindStringSubmatch(s)
			if v, ok := os.LookupEnv(m[1]); ok && (v != "" || m[2] == "") {
				return v
			}
			if m[2] == "" {
				missing = append(missing, m[1])
			}
			return m[3]
		})
		if missing != nil {
			return false, fmt.Errorf("dòng %d: thiếu biến môi trường %s", n.Line, strings.Join(missing, ", "))
		}
		n.Tag, n.Style = "", 0 // để "${CAP}" thành số khi cần
		return true, nil
	}
	for i, c := range n.Content {
		if n.Kind == yaml.MappingNode && i%2 == 0 {
			continue
		}
		ch, err := expandEnv(c)
		if err != nil {
			return false, err
		}
		changed = changed || ch
	}
	return changed, nil
}

var lineRe = regexp.MustCompile(`line \d+: `)

func decode(data []byte, v any) error {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return err
	}
	expanded, err := expandEnv(&doc)
	if err != nil {
		return err
	}
	if expanded {
		if data, err = yaml.Marshal(&doc); err != nil {
			return err
		}
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(v); err != nil {
		if err == io.EOF {
			return errors.New("file rỗng")
		}
		if expanded { // số dòng đã lệch sau khi thay biến
			return errors.New(lineRe.ReplaceAllString(err.Error(), ""))
		}
		return err
	}
	return nil
}

func isLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// CheckGatewayURL kiểm tra địa chỉ /connect mà agent sẽ gọi tới.
func CheckGatewayURL(s string, insecure bool) error {
	u, err := url.Parse(s)
	if err != nil || u.Host == "" || (u.Scheme != "wss" && u.Scheme != "ws") {
		return fmt.Errorf("địa chỉ gateway %q phải có dạng wss://domain/connect", s)
	}
	if !strings.HasSuffix(u.Path, "/connect") || u.RawQuery != "" {
		return fmt.Errorf("địa chỉ gateway %q phải kết thúc bằng /connect", s)
	}
	if u.Scheme == "ws" && !insecure && !isLoopback(u.Hostname()) {
		return fmt.Errorf("%q không mã hóa, hãy dùng wss:// hoặc bật insecure", s)
	}
	return nil
}

func checkLogLevel(s *string) error {
	switch *s {
	case "":
		*s = "info"
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("log_level %q phải là debug, info, warn hoặc error", *s)
	}
	return nil
}

func orDur(p *Duration, def time.Duration) time.Duration {
	if p != nil {
		return p.D()
	}
	return def
}
