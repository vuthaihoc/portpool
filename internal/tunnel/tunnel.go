// Package tunnel ghép nhiều stream lên một kết nối WebSocket bằng yamux.
package tunnel

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/hashicorp/yamux"
)

// Conn là một phiên yamux, có ghi lại lần cuối nhận được dữ liệu.
type Conn struct {
	*yamux.Session
	raw *countingConn
}

type countingConn struct {
	net.Conn
	last atomic.Int64
}

func (c *countingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.last.Store(time.Now().UnixNano())
	}
	return n, err
}

// LastRecv trả thời điểm cuối nhận được dữ liệu từ phía bên kia.
func (c *Conn) LastRecv() time.Time { return time.Unix(0, c.raw.last.Load()) }

func config() *yamux.Config {
	c := yamux.DefaultConfig()
	c.EnableKeepAlive = false // ping trên stream điều khiển thay thế
	c.ConnectionWriteTimeout = 30 * time.Second
	c.MaxStreamWindowSize = 512 << 10
	c.LogOutput = io.Discard
	return c
}

func wrap(ws *websocket.Conn) *countingConn {
	nc := websocket.NetConn(context.Background(), ws, websocket.MessageBinary)
	ws.SetReadLimit(1 << 20) // NetConn bỏ giới hạn, đặt lại theo giao thức
	c := &countingConn{Conn: nc}
	c.last.Store(time.Now().UnixNano())
	return c
}

// Server dùng ở gateway, Client dùng ở agent.
func Server(ws *websocket.Conn) (*Conn, error) {
	c := wrap(ws)
	s, err := yamux.Server(c, config())
	return &Conn{s, c}, err
}

func Client(ws *websocket.Conn) (*Conn, error) {
	c := wrap(ws)
	s, err := yamux.Client(c, config())
	return &Conn{s, c}, err
}

// Abort đóng stream và đánh thức các Read, Write đang chờ trên nó.
// Riêng Close của yamux không đánh thức Read.
func Abort(st *yamux.Stream) {
	st.SetDeadline(time.Now().Add(-time.Second))
	st.Close()
}
