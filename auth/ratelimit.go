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
	defaultMaxConcurrent   = 64
	defaultMaxTrackedKeys  = 100000
	defaultMaxBodyBytes    = 64 * 1024
	defaultMaxRootFields   = 10
	defaultMaxNodes        = 10000
	window                 = time.Minute
)

// Limits are the rate-limit settings. See config.RateLimit for what each means.
type Limits struct {
	IssuerPerMinute int
	IPEnabled       bool
	IPPerMinute     int
	IPHeader        string
	// MaxConcurrent caps requests executing at once from non-whitelisted
	// callers and the unauthenticated endpoints (0: default, <0: no cap).
	MaxConcurrent int
	// MaxTrackedKeys bounds the issuer and client-IP counters (LRU eviction).
	MaxTrackedKeys int
	// GraphQLMaxBodyBytes and GraphQLMaxRootFields bound one /graphql request.
	GraphQLMaxBodyBytes  int64
	GraphQLMaxRootFields int
	// GraphQLMaxNodes bounds how many selections the pre-execution analysis
	// of one request may visit.
	GraphQLMaxNodes int
}

// LimitsFromConfig reads the rate-limit settings from config.Default.
func LimitsFromConfig() Limits {
	c := config.Default.RateLimit
	return Limits{
		IssuerPerMinute: c.IssuerPerMinute,
		IPEnabled:       c.IPEnabled,
		IPPerMinute:     c.IPPerMinute,
		IPHeader:        c.IPHeader,
		MaxConcurrent:   c.MaxConcurrent,
		MaxTrackedKeys:  c.MaxTrackedKeys,

		GraphQLMaxBodyBytes:  config.Default.GraphQL.MaxBodyBytes,
		GraphQLMaxRootFields: config.Default.GraphQL.MaxRootFields,
		GraphQLMaxNodes:      config.Default.GraphQL.MaxNodes,
	}
}

// Limiter holds the quota counters shared by every entry point (REST and
// GraphQL), so one caller cannot get a fresh allowance by switching between
// them.
type Limiter struct {
	limits Limits
	issuer func(http.Handler) http.Handler
	ip     func(http.Handler) http.Handler
	// sem holds one token per in-flight request; nil means no cap.
	sem chan struct{}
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
	if l.MaxConcurrent == 0 {
		l.MaxConcurrent = defaultMaxConcurrent
	}
	if l.MaxTrackedKeys <= 0 {
		l.MaxTrackedKeys = defaultMaxTrackedKeys
	}
	if l.GraphQLMaxBodyBytes <= 0 {
		l.GraphQLMaxBodyBytes = defaultMaxBodyBytes
	}
	if l.GraphQLMaxRootFields <= 0 {
		l.GraphQLMaxRootFields = defaultMaxRootFields
	}
	if l.GraphQLMaxNodes <= 0 {
		l.GraphQLMaxNodes = defaultMaxNodes
	}
	lim := &Limiter{limits: l}
	if l.MaxConcurrent > 0 {
		lim.sem = make(chan struct{}, l.MaxConcurrent)
	}
	// The issuer quota is keyed by the issuer *address*, never by the raw
	// Authorization header: every ECDSA signature differs, so keying on the
	// header would hand out a new bucket per token.
	lim.issuer = httprate.Limit(l.IssuerPerMinute, window, httprate.WithLimitCounter(newBoundedCounter(l.MaxTrackedKeys)), httprate.WithKeyFuncs(func(r *http.Request) (string, error) {
		if c, ok := r.Context().Value(TokenCtxKey).(*Claims); ok {
			return "issuer:" + strings.ToLower(c.Address), nil
		}
		// Unreachable when used through the middlewares here; fail closed into
		// a single shared bucket rather than skipping the limit.
		return "issuer:", nil
	}))
	if l.IPEnabled {
		lim.ip = httprate.Limit(l.IPPerMinute, window, httprate.WithLimitCounter(newBoundedCounter(l.MaxTrackedKeys)), httprate.WithKeyFuncs(func(r *http.Request) (string, error) {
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

// concurrent caps how many requests run at once, whoever they claim to be: a
// request that finds every slot taken gets 503 instead of queueing. It does not
// depend on the client address or on the issuer, so neither rotating IP
// headers nor minting new signing keys gets around it.
func (l *Limiter) concurrent(next http.Handler) http.Handler {
	if l.sem == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case l.sem <- struct{}{}:
			defer func() { <-l.sem }()
			next.ServeHTTP(w, r)
		default:
			w.Header().Set("Retry-After", "1")
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		}
	})
}

// anonymous guards endpoints that need no token: per-IP quota (if enabled),
// then the concurrency cap.
func (l *Limiter) anonymous(next http.Handler) http.Handler {
	return l.byIP(l.concurrent(next))
}

// byIssuerAndIP guards an authenticated, non-whitelisted request: per-IP quota
// (if enabled), per-issuer quota, then the concurrency cap.
func (l *Limiter) byIssuerAndIP(next http.Handler) http.Handler {
	return l.byIP(l.issuer(l.concurrent(next)))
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
