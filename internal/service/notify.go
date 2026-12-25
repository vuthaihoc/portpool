package service

import (
	"net"
	"os"
)

// SetStatus gửi trạng thái cho systemd để hiện trong "systemctl status". Không chạy dưới systemd thì bỏ qua.
func SetStatus(text string) {
	path := os.Getenv("NOTIFY_SOCKET")
	if path == "" {
		return
	}
	c, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		return
	}
	defer c.Close()
	c.Write([]byte("STATUS=" + text + "\n"))
}
