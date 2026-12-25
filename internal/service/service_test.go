package service

import (
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestUnit(t *testing.T) {
	u := Unit(45 * time.Second)
	for _, want := range []string{
		"ExecStart=/usr/local/bin/portpool agent -c /etc/portpool/agent.yaml\n",
		"User=portpool\n", "Restart=always\n", "StartLimitIntervalSec=0\n",
		"TimeoutStopSec=55\n", // dài hơn shutdown_timeout để kịp làm nốt request
		"WantedBy=multi-user.target\n",
	} {
		if !strings.Contains(u, want) {
			t.Errorf("thiếu %q", want)
		}
	}
	if strings.Contains(u, "%!") {
		t.Errorf("sai tham số định dạng:\n%s", u)
	}
}

func TestSetStatus(t *testing.T) {
	t.Setenv("NOTIFY_SOCKET", "")
	SetStatus("bỏ qua khi không có systemd")

	path := filepath.Join(t.TempDir(), "s")
	c, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		t.Skip("không có unix socket:", err)
	}
	defer c.Close()
	t.Setenv("NOTIFY_SOCKET", path)
	SetStatus(StatusConnected)
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	b := make([]byte, 256)
	n, err := c.Read(b)
	if err != nil || string(b[:n]) != "STATUS="+StatusConnected+"\n" {
		t.Fatalf("nhận %q, %v", b[:n], err)
	}
}
