#!/usr/bin/env bash
# Thử cài agent thành service systemd. Chạy bằng root trên máy dùng một lần (CI hoặc container có systemd):
#   test/systemd.sh <đường dẫn portpool>
set -euo pipefail
bin=$(readlink -f "$1")
command -v curl python3 >/dev/null || { echo "cần curl và python3"; exit 1; }
[[ $EUID == 0 && -d /run/systemd/system ]] || { echo "cần root và systemd"; exit 1; }
[[ ! -e /etc/portpool && ! -e /etc/systemd/system/portpool-agent.service ]] || { echo "máy này đã có portpool, không chạy thử ở đây"; exit 1; }

tmp=$(mktemp -d); gw=; web=
cleanup() {
    local rc=$?
    [[ $rc == 0 ]] || { echo "--- THẤT BẠI"; systemctl status portpool-agent --no-pager || true; journalctl -u portpool-agent -n 30 --no-pager -o cat || true; tail -20 "$tmp/gw.log"; }
    "$bin" service uninstall --purge >/dev/null 2>&1 || true
    kill $gw $web 2>/dev/null || true
    rm -rf "$tmp"
}
trap cleanup EXIT
step() { echo "== $*"; }
fail() { echo "SAI: $*"; exit 1; }
wait_for() { local i; for ((i = 0; i < 60; i++)); do eval "$1" && return; sleep 0.25; done; fail "chờ quá lâu: $1"; }
get() { curl -s -m 5 -o /dev/null -w '%{http_code}' -H 'Host: web.test' http://127.0.0.1:18080/; }
pid() { systemctl show -p MainPID portpool-agent | cut -d= -f2; }

cat > "$tmp/gateway.yaml" <<'Y'
listen: { public: 127.0.0.1:18080, agent: 127.0.0.1:18081, admin: 127.0.0.1:19090 }
agent_url: ws://127.0.0.1:18081/connect
services:
  web: { routes: [web.test], queue: { no_worker_timeout: 1s } }
Y
mkdir "$tmp/www"; echo ok > "$tmp/www/index.html"
(cd "$tmp/www" && exec python3 -m http.server 18000 --bind 127.0.0.1) >/dev/null 2>&1 & web=$!
"$bin" gateway -c "$tmp/gateway.yaml" 2>"$tmp/gw.log" & gw=$!
wait_for 'curl -s -o /dev/null http://127.0.0.1:19090/healthz && curl -s -o /dev/null http://127.0.0.1:18000/'

step "join --install bằng đúng lệnh gen in ra"
join=$("$bin" gen may1 -c "$tmp/gateway.yaml" --service web --to 127.0.0.1:18000 --cap 2 2>/dev/null)
[[ $join == *" --install" ]] || fail "gen không in --install"
"$bin" ${join#portpool }
[[ $(get) == 200 ]] || fail "gateway trả $(get)"

step "quyền"
[[ $(ps -o user= -p "$(pid)") == portpool ]] || fail "không chạy bằng user portpool"
[[ $(stat -c '%U:%G %a' /etc/portpool/agent.token) == "root:portpool 640" ]] || fail "quyền agent.token"
systemctl is-enabled -q portpool-agent || fail "chưa bật cùng máy"

step "tự chạy lại sau kill -9"
old=$(pid); kill -9 "$old"
wait_for '[[ $(pid) != 0 && $(pid) != '"$old"' ]] && [[ $(get) == 200 ]]'

step "nạp lại cấu hình không đổi tiến trình"
old=$(pid); sed -i 's/cap: 2/cap: 7/' /etc/portpool/agent.yaml; systemctl reload portpool-agent
wait_for '"$bin" status --admin 127.0.0.1:19090 | grep -q "0/7"'
[[ $(pid) == "$old" ]] || fail "tiến trình bị đổi"

step "cài lại được nhiều lần"
"$bin" service install 2>/dev/null
[[ $(get) == 200 ]] || fail "gateway trả $(get)"

step "join không có --install bị từ chối khi đã có service"
! "$bin" join x --service web --to 127.0.0.1:18000 --cap 1 2>/dev/null || fail "không từ chối"

step "đổi token bằng gen lần hai"
join=$("$bin" gen may1 -c "$tmp/gateway.yaml" --service web --to 127.0.0.1:18000 --cap 3 2>/dev/null)
"$bin" ${join#portpool } 2>/dev/null
[[ $(get) == 200 ]] || fail "gateway trả $(get)"

step "gỡ"
"$bin" service uninstall
[[ -e /etc/portpool/agent.yaml && ! -e /etc/systemd/system/portpool-agent.service ]] || fail "gỡ sai"
"$bin" service uninstall --purge
[[ ! -e /etc/portpool ]] || fail "còn /etc/portpool"
wait_for '[[ $(get) == 503 ]]'
echo "ĐẠT"
