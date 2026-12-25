// portpool biến một port HTTP trên máy bất kỳ thành worker của một dịch vụ public.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"go.yaml.in/yaml/v3"

	"portpool/internal/agent"
	"portpool/internal/config"
	"portpool/internal/gateway"
	"portpool/internal/protocol"
	"portpool/internal/service"
)

const installURL = "https://vuthaihoc.github.io/portpool/install.sh"

const usage = `portpool %s

Máy gateway:
  portpool gateway [-c gateway.yaml]          chạy gateway
  portpool gen <agent> --service tts --to localhost:8000 --cap 10
                                              thêm agent, in lệnh join để dán vào máy worker
  portpool revoke <agent>                     xóa agent và ngắt kết nối
  portpool status                             xem agent, tải và hàng đợi

Máy worker:
  portpool join <mã> --service tts --to localhost:8000 --cap 10 --install
                                              tham gia và cài agent thành service systemd
                                              (bỏ --install để chạy ngay tại terminal)
  portpool agent [-c agent.yaml]              chạy agent đã tham gia
  portpool service install                    cài agent đã tham gia thành service systemd
  portpool service uninstall [--purge]        gỡ service, --purge xóa cả cấu hình và token

Chung:
  portpool check -c <file>                    kiểm tra config
  portpool version

Thêm -h sau mỗi lệnh để xem tùy chọn.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, usage, protocol.Version)
		os.Exit(2)
	}
	cmds := map[string]func([]string) error{
		"gateway": cmdGateway, "agent": cmdAgent, "join": cmdJoin, "gen": cmdGen,
		"service": cmdService, "revoke": cmdRevoke, "status": cmdStatus, "check": cmdCheck,
		"version": func([]string) error { fmt.Println(protocol.Version); return nil },
		"help":    func([]string) error { fmt.Printf(usage, protocol.Version); return nil },
	}
	cmd := cmds[strings.TrimLeft(os.Args[1], "-")]
	if cmd == nil {
		fmt.Fprintf(os.Stderr, "không có lệnh %q\n\n"+usage, os.Args[1], protocol.Version)
		os.Exit(2)
	}
	if err := cmd(os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "lỗi:", err)
		os.Exit(1)
	}
}

func defaultPath(name string) string {
	if os.Geteuid() == 0 {
		return filepath.Join("/etc/portpool", name)
	}
	dir, err := os.UserConfigDir()
	if err != nil {
		return name
	}
	return filepath.Join(dir, "portpool", name)
}

// parse tách tham số vị trí đầu tiên rồi đọc các cờ còn lại.
func parse(fs *flag.FlagSet, args []string, positional string) (string, error) {
	var pos string
	if positional != "" && len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		pos, args = args[0], args[1:]
	}
	fs.Parse(args)
	if positional != "" && pos == "" && fs.NArg() == 1 {
		return fs.Arg(0), nil
	}
	if fs.NArg() > 0 {
		return "", fmt.Errorf("tham số thừa: %s", strings.Join(fs.Args(), " "))
	}
	if positional != "" && pos == "" {
		return "", fmt.Errorf("thiếu %s", positional)
	}
	return pos, nil
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	l.UnmarshalText([]byte(level))
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}

// signals gọi reload khi có SIGHUP và trả về khi được yêu cầu dừng. Tín hiệu dừng thứ hai thoát ngay.
func signals(log *slog.Logger, reload func() error) {
	ch := make(chan os.Signal, 4)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	for s := range ch {
		if s != syscall.SIGHUP {
			go func() {
				for s := range ch {
					if s != syscall.SIGHUP {
						os.Exit(1)
					}
				}
			}()
			return
		}
		if err := reload(); err != nil {
			log.Error("config mới có lỗi, giữ config đang chạy", "err", err)
		}
	}
}

func cmdGateway(args []string) error {
	fs := flag.NewFlagSet("gateway", flag.ExitOnError)
	path := fs.String("c", defaultPath("gateway.yaml"), "đường dẫn gateway.yaml")
	if _, err := parse(fs, args, ""); err != nil {
		return err
	}
	cfg, err := config.LoadGateway(*path)
	if err != nil {
		return err
	}
	log := newLogger(cfg.LogLevel)
	g, err := gateway.New(*path, log)
	if err != nil {
		return err
	}
	if err := g.Start(); err != nil {
		return err
	}
	signals(log, g.Reload)
	g.Shutdown()
	return nil
}

func runAgent(path string) error {
	cfg, err := config.LoadAgent(path)
	if err != nil {
		return err
	}
	log := newLogger(cfg.LogLevel)
	a, err := agent.New(path, log)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		signals(log, a.Reload)
		cancel()
	}()
	a.Run(ctx)
	return nil
}

func cmdAgent(args []string) error {
	fs := flag.NewFlagSet("agent", flag.ExitOnError)
	path := fs.String("c", defaultPath("agent.yaml"), "đường dẫn agent.yaml")
	if _, err := parse(fs, args, ""); err != nil {
		return err
	}
	if _, err := os.Stat(*path); errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("chưa có %s, hãy chạy lệnh join do gateway tạo ra", *path)
	}
	return runAgent(*path)
}

func cmdJoin(args []string) error {
	fs := flag.NewFlagSet("join", flag.ExitOnError)
	o := agent.JoinOptions{}
	fs.StringVar(&o.Config, "c", defaultPath("agent.yaml"), "đường dẫn agent.yaml sẽ tạo")
	fs.StringVar(&o.Service, "service", "", "tên service")
	fs.StringVar(&o.To, "to", "", "địa chỉ service local, ví dụ localhost:8000")
	fs.IntVar(&o.Cap, "cap", 0, "số request đồng thời")
	fs.Float64Var(&o.RPS, "rps", 0, "số request bắt đầu mỗi giây, 0 là không giới hạn")
	fs.StringVar(&o.Health, "health", "", "đường dẫn health check, ví dụ /up")
	fs.BoolVar(&o.Insecure, "insecure", false, "cho phép ws:// không mã hóa")
	fs.BoolVar(&o.Force, "force", false, "tham gia lại, ghi đè cấu hình cũ")
	noRun := fs.Bool("no-run", false, "chỉ ghi cấu hình, không chạy agent")
	install := fs.Bool("install", false, "cài thành service systemd, tự chạy cùng máy (cần root)")
	var err error
	if o.Code, err = parse(fs, args, "mã tham gia"); err != nil {
		return err
	}
	if *install {
		if *noRun {
			return errors.New("--install và --no-run không dùng cùng nhau")
		}
		if err := service.Supported(); err != nil {
			return err
		}
		if o.Config != service.Config {
			return fmt.Errorf("--install chỉ dùng cấu hình ở %s, hãy bỏ -c", service.Config)
		}
	} else if o.Config == service.Config && service.Installed() && !*noRun {
		return errors.New("máy này đã cài agent thành service, hãy thêm --install để cập nhật service đó")
	}
	joined, err := agent.Join(context.Background(), o)
	if err != nil {
		return err
	}
	if joined {
		fmt.Fprintf(os.Stderr, "Đã tham gia, cấu hình ở %s\n", o.Config)
	} else {
		fmt.Fprintf(os.Stderr, "Máy này đã tham gia từ trước, dùng %s (thêm --force để tham gia lại)\n", o.Config)
	}
	if *noRun {
		return nil
	}
	if *install {
		return service.Install(os.Stderr)
	}
	return runAgent(o.Config)
}

func cmdService(args []string) error {
	fs := flag.NewFlagSet("service", flag.ExitOnError)
	purge := fs.Bool("purge", false, "uninstall: xóa cả cấu hình và token")
	action, err := parse(fs, args, "install hoặc uninstall")
	if err != nil {
		return err
	}
	switch {
	case action == "install" && !*purge:
		return service.Install(os.Stderr)
	case action == "uninstall":
		return service.Uninstall(os.Stderr, *purge)
	}
	return errors.New("cách dùng: portpool service install | portpool service uninstall [--purge]")
}

func cmdGen(args []string) error {
	fs := flag.NewFlagSet("gen", flag.ExitOnError)
	path := fs.String("c", defaultPath("gateway.yaml"), "đường dẫn gateway.yaml")
	service := fs.String("service", "", "service ghi trong lệnh join")
	to := fs.String("to", "localhost:PORT", "địa chỉ service trên máy worker")
	cap := fs.Int("cap", 0, "số request đồng thời")
	health := fs.String("health", "", "đường dẫn health check, ví dụ /up")
	allowFlag := fs.String("allow", "", "các service được phép, cách nhau bằng dấu phẩy")
	install := fs.Bool("install", true, "thêm --install vào lệnh join, --install=false để chạy tại terminal")
	expires := fs.Duration("expires", time.Hour, "thời hạn của mã")
	name, err := parse(fs, args, "tên agent")
	if err != nil {
		return err
	}
	cfg, err := config.LoadGateway(*path)
	if err != nil {
		return err
	}
	if !protocol.ValidName(name) {
		return fmt.Errorf("tên agent %q chỉ được gồm a-z, 0-9, - và tối đa 32 ký tự", name)
	}
	if cfg.AgentURL == "" {
		return errors.New("cần khai báo agent_url trong gateway.yaml, ví dụ wss://gw.example.com/connect")
	}
	if *service == "" {
		return errors.New("thiếu --service")
	}
	if *expires <= 0 {
		return errors.New("--expires phải lớn hơn 0")
	}
	allow := []string{*service}
	for _, s := range strings.Split(*allowFlag, ",") {
		if s = strings.TrimSpace(s); s != "" {
			allow = append(allow, s)
		}
	}
	for _, s := range allow {
		if cfg.Services[s] == nil {
			return fmt.Errorf("service %q chưa có trong gateway.yaml", s)
		}
	}
	code := protocol.JoinCode{V: 1, URL: cfg.AgentURL, Agent: name, Secret: protocol.RandomID(32)}.String()
	existed := false
	_, err = config.UpdateAgents(cfg.AgentsFile, func(a config.Agents) error {
		e := a[name]
		if existed = e != nil; !existed {
			e = &config.AgentEntry{}
			a[name] = e
		}
		if *allowFlag == "" { // không nêu --allow thì giữ quyền đã có
			allow = append(allow, e.Allow...)
		}
		slices.Sort(allow)
		e.Allow = slices.Compact(allow)
		e.Join = &config.JoinState{CodeHash: protocol.Hash(code), Expires: time.Now().Add(*expires).UTC().Truncate(time.Second)}
		return nil
	})
	if err != nil {
		return err
	}

	capText := "CAP"
	if *cap > 0 {
		capText = strconv.Itoa(*cap)
	}
	cmd := fmt.Sprintf("portpool join %s --service %s --to %s --cap %s", code, *service, *to, capText)
	if *health != "" {
		cmd += " --health " + *health
	}
	if config.CheckGatewayURL(cfg.AgentURL, false) != nil {
		cmd += " --insecure"
	}
	if *install {
		cmd += " --install"
	}
	if existed {
		cmd += " --force"
		fmt.Fprintf(os.Stderr, "Agent %s đã có. Khi lệnh dưới được chạy, token cũ sẽ hết hiệu lực.\n", name)
	}
	fmt.Fprintf(os.Stderr, "Chạy lệnh này trên máy worker trong vòng %s, chỉ dùng được một lần:\n\n", *expires)
	fmt.Println(cmd)
	if *install {
		fmt.Fprintln(os.Stderr, "\n--install cài thành service systemd nên cần root (thêm sudo ở đầu nếu cần). Bỏ --install để chạy ngay tại terminal.")
	}
	fmt.Fprintf(os.Stderr, "\nMáy worker chưa có portpool thì cài và tham gia bằng một lệnh:\n\ncurl -fsSL %s | sh -s -- %s\n", installURL, strings.TrimPrefix(cmd, "portpool "))
	return nil
}

func cmdRevoke(args []string) error {
	fs := flag.NewFlagSet("revoke", flag.ExitOnError)
	path := fs.String("c", defaultPath("gateway.yaml"), "đường dẫn gateway.yaml")
	name, err := parse(fs, args, "tên agent")
	if err != nil {
		return err
	}
	cfg, err := config.LoadGateway(*path)
	if err != nil {
		return err
	}
	_, err = config.UpdateAgents(cfg.AgentsFile, func(a config.Agents) error {
		if a[name] == nil {
			return fmt.Errorf("không có agent %q", name)
		}
		delete(a, name)
		return nil
	})
	if err == nil {
		fmt.Printf("Đã thu hồi %s\n", name)
	}
	return err
}

func cmdStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	path := fs.String("c", defaultPath("gateway.yaml"), "đường dẫn gateway.yaml")
	admin := fs.String("admin", "", "địa chỉ cổng admin, mặc định lấy từ gateway.yaml")
	asJSON := fs.Bool("json", false, "in JSON")
	if _, err := parse(fs, args, ""); err != nil {
		return err
	}
	if *admin == "" {
		cfg, err := config.LoadGateway(*path)
		if err != nil {
			return err
		}
		*admin = cfg.Admin
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + *admin + "/status")
	if err != nil {
		return fmt.Errorf("gateway có đang chạy không? %w", err)
	}
	defer resp.Body.Close()
	if *asJSON {
		_, err := io.Copy(os.Stdout, resp.Body)
		return err
	}
	var st gateway.Status
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return err
	}
	if len(st.Workers) == 0 {
		fmt.Println("Chưa có agent nào kết nối.")
	} else {
		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "AGENT\tTRẠNG THÁI\tSERVICE\tĐANG CHẠY\tSẴN SÀNG\tKẾT NỐI TỪ\tĐỊA CHỈ")
		for _, w := range st.Workers {
			names := make([]string, 0, len(w.Services))
			for n := range w.Services {
				names = append(names, n)
			}
			slices.Sort(names)
			for _, n := range names {
				s := w.Services[n]
				ready := "có"
				if !s.Ready {
					ready = "không"
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%d/%d\t%s\t%s\t%s\n", w.Agent, w.State, n, s.InFlight, s.Cap, ready,
					w.Connected.Local().Format("02/01 15:04:05"), w.Remote)
			}
		}
		tw.Flush()
	}
	for s, n := range st.Queues {
		fmt.Printf("Hàng đợi %s: %d\n", s, n)
	}
	return nil
}

func cmdCheck(args []string) error {
	fs := flag.NewFlagSet("check", flag.ExitOnError)
	path := fs.String("c", "", "file cần kiểm tra")
	if _, err := parse(fs, args, ""); err != nil {
		return err
	}
	if *path == "" {
		return errors.New("thiếu -c <file>")
	}
	data, err := os.ReadFile(*path)
	if err != nil {
		return err
	}
	var keys map[string]any
	if err := yaml.Unmarshal(data, &keys); err != nil {
		return err
	}
	var warnings []string
	kind := "gateway"
	if _, ok := keys["gateway"]; ok {
		kind = "agent"
		a, err := config.LoadAgent(*path)
		if err != nil {
			return err
		}
		warnings = a.Warnings
	} else {
		g, err := config.LoadGateway(*path)
		if err != nil {
			return err
		}
		warnings = g.Warnings
		agents, err := config.LoadAgents(g.AgentsFile)
		if err != nil {
			return err
		}
		for name, e := range agents {
			for _, s := range e.Allow {
				if g.Services[s] == nil {
					return fmt.Errorf("%s: agent %s được phép dùng service %q nhưng service này chưa khai báo", g.AgentsFile, name, s)
				}
			}
		}
	}
	for _, w := range warnings {
		fmt.Println("cảnh báo:", w)
	}
	fmt.Printf("%s: hợp lệ (%s)\n", *path, kind)
	return nil
}
