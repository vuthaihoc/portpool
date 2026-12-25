package gateway

import (
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"

	"portpool/internal/config"
	"portpool/internal/protocol"
)

// match tìm service theo domain và đường dẫn, trả về đích sẽ gửi cho service.
func match(cfg *config.Gateway, r *http.Request) (svc *config.Service, target, prefix string, e *gwError) {
	raw := r.RequestURI
	if !strings.HasPrefix(raw, "/") {
		if !r.URL.IsAbs() {
			return nil, "", "", errBadPath
		}
		raw = r.URL.RequestURI()
	}
	path, _, _ := strings.Cut(raw, "?")
	decoded, err := url.PathUnescape(path)
	if err != nil {
		return nil, "", "", errBadPath
	}
	for _, seg := range strings.FieldsFunc(decoded, func(c rune) bool { return c == '/' || c == '\\' }) {
		if seg == "." || seg == ".." {
			return nil, "", "", errBadPath
		}
	}

	var best *config.Route
	routes := cfg.Routes[hostOnly(r.Host)]
	for i := range routes {
		rt := &routes[i]
		if rt.Path != "" && path != rt.Path && !strings.HasPrefix(path, rt.Path+"/") {
			continue
		}
		if best == nil || len(rt.Path) > len(best.Path) {
			best = rt
		}
	}
	if best == nil {
		return nil, "", "", errNoRoute
	}
	if best.Path != "" && best.Service.StripPath {
		prefix = best.Path
		raw = raw[len(prefix):]
		if !strings.HasPrefix(raw, "/") {
			raw = "/" + raw
		}
	}
	return best.Service, raw, prefix, nil
}

func hostOnly(h string) string {
	if host, _, err := net.SplitHostPort(h); err == nil {
		h = host
	}
	return strings.ToLower(strings.TrimSuffix(h, "."))
}

func peerIP(r *http.Request) netip.Addr {
	ap, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil {
		return netip.Addr{}
	}
	return ap.Addr().Unmap()
}

func trusted(cfg *config.Gateway, ip netip.Addr) bool {
	for _, p := range cfg.TrustedProxies {
		if ip.IsValid() && p.Contains(ip) {
			return true
		}
	}
	return false
}

// remoteFor trả IP thật của phía gọi tới, chỉ dùng để ghi log và /status.
func remoteFor(r *http.Request, cfg *config.Gateway) string {
	_, real := forwardedFor(cfg, r)
	return real
}

// forwardedFor tính X-Forwarded-For và X-Real-IP.
func forwardedFor(cfg *config.Gateway, r *http.Request) (chain, real string) {
	peer := peerIP(r)
	if !peer.IsValid() {
		return "", ""
	}
	if !trusted(cfg, peer) {
		return peer.String(), peer.String()
	}
	var hops []string
	for _, h := range strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",") {
		if h = strings.TrimSpace(h); h != "" {
			hops = append(hops, h)
		}
	}
	real = peer.String()
	for i := len(hops) - 1; i >= 0; i-- {
		ip, err := netip.ParseAddr(hops[i])
		if err != nil {
			break
		}
		real = ip.Unmap().String()
		if !trusted(cfg, ip.Unmap()) {
			break
		}
	}
	return strings.Join(append(hops, peer.String()), ", "), real
}

// forwardHeaders là các header chuẩn của reverse proxy gửi kèm tới service.
func forwardHeaders(cfg *config.Gateway, r *http.Request, prefix, requestID string) map[string]string {
	trust := trusted(cfg, peerIP(r))
	from := func(name, def string) string {
		if v := r.Header.Get(name); trust && v != "" {
			return v
		}
		return def
	}
	chain, real := forwardedFor(cfg, r)
	proto := from("X-Forwarded-Proto", "http")
	host := from("X-Forwarded-Host", r.Host)
	port := map[string]string{"http": "80", "https": "443"}[proto]
	if _, p, err := net.SplitHostPort(host); err == nil {
		port = p
	}
	return map[string]string{
		"X-Forwarded-For":    chain,
		"X-Real-Ip":          real,
		"X-Forwarded-Proto":  proto,
		"X-Forwarded-Host":   host,
		"X-Forwarded-Port":   from("X-Forwarded-Port", port),
		"X-Forwarded-Prefix": from("X-Forwarded-Prefix", "") + prefix,
		"X-Request-Id":       requestID,
	}
}

func requestID(cfg *config.Gateway, r *http.Request) string {
	id := r.Header.Get("X-Request-Id")
	ok := id != "" && len(id) <= 128 && !strings.ContainsFunc(id, func(c rune) bool { return c <= ' ' || c > '~' })
	if ok && trusted(cfg, peerIP(r)) {
		return id
	}
	return protocol.RandomID(12)
}
