package auth

import (
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/httprate"
	"github.com/iotexproject/iotex-analyser-api/config"
)

var (
	whitelistID = []string{
		"io1k768lhjwwf89qd4fqt6gpheqvzqfz7mxept4tp",
		"io1qe0pzeypsjrcrrnt5u2w3kqtj9cc446c0gwss7",
		"io149jw3s2uqk74txgnmvx09kuhva5jm0rj9sulnm", // iotexscan-v4 service key
	}
)

// IsWhitelistedIssuer reports whether an issuer address is exempt from every
// rate limit.
func IsWhitelistedIssuer(addr string) bool {
	for _, id := range whitelistID {
		if strings.EqualFold(id, addr) {
			return true
		}
	}
	return false
}

// Defaults applied when a limit is left unset (zero or negative) in the config.
const (
	defaultIssuerPerMinute = 5
	defaultIPPerMinute     = 120
	defaultIPHeader        = "X-Real-IP"
	window                 = time.Minute
)

// Limits are the rate-limit settings. See config.RateLimit for what each means.
type Limits struct {
	IssuerPerMinute int
	IPEnabled       bool
	IPPerMinute     int
	IPHeader        string
}

// LimitsFromConfig reads the rate-limit settings from config.Default.
func LimitsFromConfig() Limits {
	c := config.Default.RateLimit
	return Limits{
		IssuerPerMinute: c.IssuerPerMinute,
		IPEnabled:       c.IPEnabled,
		IPPerMinute:     c.IPPerMinute,
		IPHeader:        c.IPHeader,
	}
}

// Limiter holds the quota counters shared by every entry point (REST and
// GraphQL), so one caller cannot get a fresh allowance by switching between
// them.
type Limiter struct {
	limits Limits
	issuer func(http.Handler) http.Handler
	ip     func(http.Handler) http.Handler
}

// NewLimiter builds a Limiter. Unset (non-positive) numbers and an empty
// header name fall back to the defaults.
func NewLimiter(l Limits) *Limiter {
	if l.IssuerPerMinute <= 0 {
		l.IssuerPerMinute = defaultIssuerPerMinute
	}
	if l.IPPerMinute <= 0 {
		l.IPPerMinute = defaultIPPerMinute
	}
	if l.IPHeader == "" {
		l.IPHeader = defaultIPHeader
	}
	lim := &Limiter{limits: l}
	// The issuer quota is keyed by the issuer *address*, never by the raw
	// Authorization header: every ECDSA signature differs, so keying on the
	// header would hand out a new bucket per token.
	lim.issuer = httprate.Limit(l.IssuerPerMinute, window, httprate.WithKeyFuncs(func(r *http.Request) (string, error) {
		if c, ok := r.Context().Value(TokenCtxKey).(*Claims); ok {
			return "issuer:" + strings.ToLower(c.Address), nil
		}
		// Unreachable when used through the middlewares here; fail closed into
		// a single shared bucket rather than skipping the limit.
		return "issuer:", nil
	}))
	if l.IPEnabled {
		lim.ip = httprate.Limit(l.IPPerMinute, window, httprate.WithKeyFuncs(func(r *http.Request) (string, error) {
			return "ip:" + ClientIP(r, l.IPHeader), nil
		}))
	}
	return lim
}

// Limits returns the effective settings, with defaults filled in.
func (l *Limiter) Limits() Limits { return l.limits }

// byIP applies the per-client-IP quota when it is enabled, and is a
// pass-through otherwise.
func (l *Limiter) byIP(next http.Handler) http.Handler {
	if l.ip == nil {
		return next
	}
	return l.ip(next)
}

// byIssuerAndIP applies the per-IP quota (if enabled) and then the per-issuer
// quota.
func (l *Limiter) byIssuerAndIP(next http.Handler) http.Handler {
	return l.byIP(l.issuer(next))
}

// ClientIP returns the caller's address for rate limiting. It prefers the
// value of header (set by the reverse proxy) when that parses as an IP, and
// otherwise falls back to the connection's RemoteAddr. IPv6 addresses are
// reduced to their /64 prefix so a host cannot rotate through its own subnet.
//
// The header is only trustworthy when every request reaches this service via a
// proxy that overwrites it; see the README before enabling the IP quota.
func ClientIP(r *http.Request, header string) string {
	ip := ""
	if header != "" {
		v := strings.TrimSpace(r.Header.Get(header))
		if parsed := net.ParseIP(v); parsed != nil {
			ip = parsed.String()
		}
	}
	if ip == "" {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			host = r.RemoteAddr
		}
		if parsed := net.ParseIP(host); parsed != nil {
			ip = parsed.String()
		} else {
			ip = host
		}
	}
	if parsed := net.ParseIP(ip); parsed != nil && parsed.To4() == nil {
		return parsed.Mask(net.CIDRMask(64, 128)).String()
	}
	return ip
}
