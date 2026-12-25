#!/bin/sh
# Cài portpool:
#   curl -fsSL https://vuthaihoc.github.io/portpool/install.sh | sh
# Cài rồi chạy luôn một lệnh của portpool:
#   curl -fsSL https://vuthaihoc.github.io/portpool/install.sh | sh -s -- join ppj_... --install
#
# PORTPOOL_VERSION  bản cần cài, ví dụ v0.1.0 (mặc định: mới nhất)
# PORTPOOL_DIR      thư mục cài (mặc định: /usr/local/bin)
# PORTPOOL_URL      nơi chứa các file của bản phát hành, dùng khi tự lưu trữ
set -eu

die() { echo "Lỗi: $*" >&2; exit 1; }
has() { command -v "$1" >/dev/null 2>&1; }

fetch() { # url, file
    has curl || has wget || die "cần curl hoặc wget"
    # Thử lại cả khi 404, vì GitHub có thể trả nhầm 404 trong vài phút đầu sau khi phát hành.
    for wait in 1 3 5 0; do
        if has curl; then curl -fsSL -o "$2" "$1" && return
        else wget -qO "$2" "$1" && return; fi
        if [ "$wait" != 0 ]; then echo "Thử lại sau ${wait}s..." >&2; sleep "$wait"; fi
    done
    return 1
}

# Đặt trong hàm để sh đọc hết script rồi mới chạy, tránh chạy dở khi mất mạng giữa chừng.
main() {
    case $(uname -s) in
        Linux) os=linux ;;
        Darwin) os=darwin ;;
        *) die "chưa hỗ trợ $(uname -s), xem https://github.com/vuthaihoc/portpool/releases" ;;
    esac
    case $(uname -m) in
        x86_64 | amd64) arch=amd64 ;;
        aarch64 | arm64) arch=arm64 ;;
        armv7*) arch=armv7 ;;
        *) die "chưa hỗ trợ CPU $(uname -m)" ;;
    esac
    file=portpool-$os-$arch
    version=${PORTPOOL_VERSION:-latest}
    repo=https://github.com/vuthaihoc/portpool/releases
    if [ "$version" = latest ]; then url=$repo/latest/download; else url=$repo/download/$version; fi
    url=${PORTPOOL_URL:-$url}
    dir=${PORTPOOL_DIR:-/usr/local/bin}

    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    trap 'exit 1' INT TERM
    echo "Tải $file ($version)..." >&2
    fetch "$url/$file" "$tmp/$file" || die "không tải được $url/$file"
    fetch "$url/checksums.txt" "$tmp/checksums.txt" || die "không tải được checksums.txt"
    want=$(awk -v f="$file" '$2 == f { print $1 }' "$tmp/checksums.txt")
    [ -n "$want" ] || die "checksums.txt không có $file"
    if has sha256sum; then got=$(sha256sum "$tmp/$file"); else got=$(shasum -a 256 "$tmp/$file"); fi
    [ "${got%% *}" = "$want" ] || die "SHA-256 không khớp, đã bỏ file tải về"
    chmod 755 "$tmp/$file"

    root=
    if [ "$(id -u)" != 0 ] && has sudo; then root=sudo; fi
    as=
    if ! mkdir -p "$dir" 2>/dev/null || [ ! -w "$dir" ]; then
        [ -n "$root" ] || die "không ghi được vào $dir, hãy chạy bằng root hoặc đặt PORTPOOL_DIR"
        as=$root
        $as mkdir -p "$dir"
    fi
    # Chép cạnh file cũ rồi đổi tên, để thay được cả khi portpool đang chạy.
    $as cp "$tmp/$file" "$dir/.portpool.new"
    $as mv -f "$dir/.portpool.new" "$dir/portpool"
    echo "Đã cài portpool $("$dir/portpool" version) vào $dir/portpool" >&2

    if [ $# -gt 0 ]; then
        as=
        for a in "$@"; do if [ "$a" = --install ]; then as=$root; fi; done
        rm -rf "$tmp"
        exec $as "$dir/portpool" "$@"
    fi
    if has systemctl && systemctl is-active --quiet portpool-agent 2>/dev/null; then
        echo "Service portpool-agent vẫn chạy bản cũ. Nâng cấp: ${root:+$root }$dir/portpool service install" >&2
    fi
    case ":$PATH:" in *":$dir:"*) ;; *) echo "Lưu ý: $dir chưa có trong PATH." >&2 ;; esac
}

main "$@"
