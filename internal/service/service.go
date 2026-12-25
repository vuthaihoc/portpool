// Package service cài agent thành service systemd.
package service

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"portpool/internal/config"
)

const (
	Name      = "portpool-agent"
	Dir       = "/etc/portpool"
	Config    = Dir + "/agent.yaml"
	tokenFile = Dir + "/agent.token"
	unitFile  = "/etc/systemd/system/" + Name + ".service"
	binary    = "/usr/local/bin/portpool"
	account   = "portpool"

	// StatusConnected là phần đầu của trạng thái khi agent đã nối được gateway.
	StatusConnected = "đã kết nối gateway"
)

// Supported kiểm tra máy có cài service được không. Gọi trước khi dùng mã tham gia, vì mã chỉ dùng một lần.
func Supported() error {
	if runtime.GOOS != "linux" {
		return errors.New("mới hỗ trợ cài service trên Linux có systemd, hãy bỏ --install để chạy trực tiếp")
	}
	if _, err := os.Stat("/run/systemd/system"); err != nil {
		return errors.New("máy này không chạy systemd, hãy bỏ --install để chạy trực tiếp")
	}
	if os.Geteuid() != 0 {
		return errors.New("cài service cần quyền root, hãy chạy lại bằng sudo")
	}
	return nil
}

// Installed cho biết service đã được cài chưa.
func Installed() bool {
	_, err := os.Stat(unitFile)
	return err == nil
}

// Unit là nội dung file service.
func Unit(shutdown time.Duration) string {
	return fmt.Sprintf(`# Do portpool tạo, cài lại sẽ ghi đè. Muốn sửa thì dùng: systemctl edit %[1]s
[Unit]
Description=portpool agent
Wants=network-online.target
After=network-online.target
StartLimitIntervalSec=0

[Service]
ExecStart=%[2]s agent -c %[3]s
ExecReload=/bin/kill -HUP $MAINPID
NotifyAccess=main
User=%[4]s
Group=%[4]s
Restart=always
RestartSec=3
TimeoutStopSec=%[5]d
LimitNOFILE=65536
NoNewPrivileges=yes
CapabilityBoundingSet=
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX

[Install]
WantedBy=multi-user.target
`, Name, binary, Config, account, int(shutdown.Seconds())+10)
}

func run(name string, args ...string) error {
	out, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

// Install cài hoặc cập nhật service theo cấu hình đã có ở Config rồi chờ agent kết nối.
func Install(log io.Writer) error {
	if err := Supported(); err != nil {
		return err
	}
	cfg, err := config.LoadAgent(Config)
	if err != nil {
		return err
	}
	gid, err := ensureAccount()
	if err != nil {
		return err
	}
	if err := installBinary(); err != nil {
		return err
	}
	if err := grant(gid); err != nil {
		return err
	}
	if err := config.WriteFileAtomic(unitFile, []byte(Unit(cfg.ShutdownTimeout)), 0o644); err != nil {
		return err
	}
	for _, args := range [][]string{{"daemon-reload"}, {"enable", Name}, {"restart", Name}} {
		if err := run("systemctl", args...); err != nil {
			return err
		}
	}
	fmt.Fprintf(log, "Đã cài service %s, tự chạy cùng máy.\n", Name)
	if err := waitConnected(20 * time.Second); err != nil {
		return err
	}
	for name, s := range cfg.Services {
		c, err := net.DialTimeout("tcp", s.Addr, 2*time.Second)
		if err != nil {
			fmt.Fprintf(log, "Cảnh báo: chưa mở được %s của service %s, agent sẽ nhận việc khi service này chạy.\n", s.Addr, name)
			continue
		}
		c.Close()
	}
	fmt.Fprintf(log, "Agent đã kết nối gateway.\n\n  Trạng thái:  systemctl status %[1]s\n  Log:         journalctl -u %[1]s -f\n  Cấu hình:    %[2]s, sửa xong chạy: systemctl reload %[1]s\n  Gỡ:          portpool service uninstall\n", Name, Config)
	return nil
}

func ensureAccount() (gid int, err error) {
	if _, err := user.Lookup(account); err != nil {
		var unknown user.UnknownUserError
		if !errors.As(err, &unknown) {
			return 0, err
		}
		args := []string{"--system", "--no-create-home", "--home-dir", "/nonexistent", "--shell", "/usr/sbin/nologin"}
		if _, err := user.LookupGroup(account); err == nil {
			args = append(args, "--gid", account)
		} else {
			args = append(args, "--user-group")
		}
		if err := run("useradd", append(args, account)...); err != nil {
			return 0, err
		}
	}
	g, err := user.LookupGroup(account)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(g.Gid)
}

// installBinary chép chính chương trình đang chạy vào chỗ cố định, vì file tải về có thể nằm trong thư mục tạm.
func installBinary() error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	a, err := os.Stat(self)
	if err != nil {
		return err
	}
	if b, err := os.Stat(binary); err == nil && os.SameFile(a, b) {
		return nil
	}
	data, err := os.ReadFile(self)
	if err != nil {
		return err
	}
	if old, err := os.ReadFile(binary); err == nil && bytes.Equal(old, data) {
		return os.Chmod(binary, 0o755)
	}
	if err := os.MkdirAll(filepath.Dir(binary), 0o755); err != nil {
		return err
	}
	return config.WriteFileAtomic(binary, data, 0o755)
}

// grant cho tài khoản của service đọc (không ghi) cấu hình và token. Các file khác trong thư mục giữ nguyên quyền.
func grant(gid int) error {
	st, err := os.Stat(Dir)
	if err != nil {
		return err
	}
	if err := os.Chmod(Dir, st.Mode().Perm()|0o055); err != nil {
		return err
	}
	for _, p := range []string{Config, tokenFile} {
		if err := os.Chown(p, 0, gid); errors.Is(err, os.ErrNotExist) && p == tokenFile {
			continue // token ghi thẳng trong agent.yaml
		} else if err != nil {
			return err
		}
		if err := os.Chmod(p, 0o640); err != nil {
			return err
		}
	}
	return nil
}

func waitConnected(limit time.Duration) error {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(300 * time.Millisecond) {
		out, _ := exec.Command("systemctl", "show", "-p", "StatusText", Name).Output()
		if strings.HasPrefix(string(out), "StatusText="+StatusConnected) {
			return nil
		}
	}
	out, _ := exec.Command("journalctl", "-u", Name, "-n", "5", "--no-pager", "-o", "cat").Output()
	return fmt.Errorf("service đã cài nhưng chưa kết nối được gateway sau %s, agent vẫn đang tự thử lại. Log gần nhất:\n%s", limit, out)
}

// Uninstall dừng và gỡ service. purge xóa thêm cấu hình và token.
func Uninstall(log io.Writer, purge bool) error {
	if err := Supported(); err != nil {
		return err
	}
	if Installed() {
		if err := run("systemctl", "disable", "--now", Name); err != nil {
			return err
		}
		if err := os.Remove(unitFile); err != nil {
			return err
		}
		if err := run("systemctl", "daemon-reload"); err != nil {
			return err
		}
		fmt.Fprintf(log, "Đã dừng và gỡ service %s.\n", Name)
	} else {
		fmt.Fprintf(log, "Service %s chưa được cài.\n", Name)
	}
	if !purge {
		fmt.Fprintf(log, "Cấu hình và token vẫn ở %s, thêm --purge để xóa.\n", Dir)
		return nil
	}
	for _, p := range []string{Config, tokenFile} {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	os.Remove(Dir) // chỉ xóa được khi rỗng
	fmt.Fprintf(log, "Đã xóa cấu hình và token. Còn lại %s và tài khoản %s.\nỞ gateway, chạy portpool revoke <agent> để thu hồi quyền.\n", binary, account)
	return nil
}
