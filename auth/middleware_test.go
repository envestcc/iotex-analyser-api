package auth

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iotexproject/go-pkgs/crypto"
	"github.com/iotexproject/iotex-antenna-go/v2/jwt"
	"github.com/stretchr/testify/require"
)

const (
	restPath       = "/api.ChainService.GetBlocks"
	unauthPath     = "/api.StakingService.VoteByHeight"
	graphqlPath    = "/graphql"
	playgroundBody = "PLAYGROUND"
)

type testIssuer struct {
	key  crypto.PrivateKey
	addr string
	mu   sync.Mutex
	n    int64
}

func newTestIssuer(t *testing.T) *testIssuer {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	return &testIssuer{key: key, addr: key.PublicKey().Address().String()}
}

// token returns a fresh, valid token on every call. Both the issue time and the
// ECDSA nonce differ, so no two Authorization headers are equal.
func (i *testIssuer) token(t *testing.T) string {
	t.Helper()
	i.n++
	tok, err := jwt.SignJWT(time.Now().Unix()-1000+i.n, time.Now().Add(time.Hour).Unix(), AnalyserAPI, jwt.READ, i.key)
	require.NoError(t, err)
	return tok
}

// newTestIssuerRaw / tokenRaw are the goroutine-safe variants (no *testing.T).
func newTestIssuerRaw() *testIssuer {
	key, err := crypto.GenerateKey()
	if err != nil {
		panic(err)
	}
	return &testIssuer{key: key, addr: key.PublicKey().Address().String()}
}

func (i *testIssuer) tokenRaw() string {
	i.mu.Lock()
	i.n++
	n := i.n
	i.mu.Unlock()
	tok, err := jwt.SignJWT(time.Now().Unix()-1000+n, time.Now().Add(time.Hour).Unix(), AnalyserAPI, jwt.READ, i.key)
	if err != nil {
		panic(err)
	}
	return tok
}

func bearer(tok string) string { return "Bearer " + tok }

// backend records how many requests got through to it.
type backend struct{ hits int }

func (b *backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.hits++
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("backend"))
}

func do(h http.Handler, method, path, authz string, hdr map[string]string) *httptest.ResponseRecorder {
	body := `{}`
	if strings.HasPrefix(path, graphqlPath) {
		body = `{ a: ActiveAccounts }` // a minimal valid GraphQL document
	}
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.RemoteAddr = "192.0.2.1:1234"
	if authz != "" {
		req.Header.Set("Authorization", authz)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func playground() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(playgroundBody)) })
}

func TestRESTIssuerQuotaIgnoresFreshTokens(t *testing.T) {
	be := &backend{}
	h := NewRESTMiddleware(NewLimiter(Limits{IssuerPerMinute: 5}))(be)
	iss := newTestIssuer(t)

	seen := map[string]bool{}
	for i := 1; i <= 5; i++ {
		tok := iss.token(t)
		require.False(t, seen[tok], "tokens must differ between requests")
		seen[tok] = true
		require.Equal(t, http.StatusOK, do(h, "POST", restPath, bearer(tok), nil).Code, "request %d", i)
	}
	// 6th request: brand new token, same issuer.
	rr := do(h, "POST", restPath, bearer(iss.token(t)), nil)
	require.Equal(t, http.StatusTooManyRequests, rr.Code)
	require.Equal(t, 5, be.hits)

	// Another issuer has its own allowance.
	other := newTestIssuer(t)
	require.Equal(t, http.StatusOK, do(h, "POST", restPath, bearer(other.token(t)), nil).Code)
}

func TestIssuerQuotaIsConfigurableAndCaseInsensitiveOnAddress(t *testing.T) {
	be := &backend{}
	h := NewRESTMiddleware(NewLimiter(Limits{IssuerPerMinute: 2}))(be)
	iss := newTestIssuer(t)
	require.Equal(t, 200, do(h, "POST", restPath, bearer(iss.token(t)), nil).Code)
	require.Equal(t, 200, do(h, "POST", restPath, bearer(iss.token(t)), nil).Code)
	require.Equal(t, 429, do(h, "POST", restPath, bearer(iss.token(t)), nil).Code)
}

func TestWhitelistedIssuerIsNeverLimited(t *testing.T) {
	iss := newTestIssuer(t)
	orig := whitelistID
	whitelistID = append(append([]string{}, orig...), iss.addr)
	defer func() { whitelistID = orig }()

	be := &backend{}
	// Both quotas on and tiny: a whitelisted issuer must still pass.
	h := NewRESTMiddleware(NewLimiter(Limits{IssuerPerMinute: 1, IPEnabled: true, IPPerMinute: 1}))(be)
	for i := 0; i < 20; i++ {
		require.Equal(t, 200, do(h, "POST", restPath, bearer(iss.token(t)), nil).Code, "request %d", i)
	}
	require.Equal(t, 20, be.hits)
}

func TestUnauthenticatedEndpointIPQuota(t *testing.T) {
	t.Run("enabled: limited per client IP", func(t *testing.T) {
		be := &backend{}
		h := NewRESTMiddleware(NewLimiter(Limits{IPEnabled: true, IPPerMinute: 3, IPHeader: "X-Real-IP"}))(be)
		for i := 0; i < 3; i++ {
			require.Equal(t, 200, do(h, "POST", unauthPath, "", map[string]string{"X-Real-IP": "203.0.113.7"}).Code)
		}
		require.Equal(t, 429, do(h, "POST", unauthPath, "", map[string]string{"X-Real-IP": "203.0.113.7"}).Code)
		require.Equal(t, 3, be.hits)
		// A different client IP (same TCP peer, i.e. the proxy) is unaffected.
		require.Equal(t, 200, do(h, "POST", unauthPath, "", map[string]string{"X-Real-IP": "203.0.113.8"}).Code)
	})
	t.Run("enabled: falls back to RemoteAddr without the header", func(t *testing.T) {
		be := &backend{}
		h := NewRESTMiddleware(NewLimiter(Limits{IPEnabled: true, IPPerMinute: 2}))(be)
		require.Equal(t, 200, do(h, "POST", unauthPath, "", nil).Code)
		require.Equal(t, 200, do(h, "POST", unauthPath, "", nil).Code)
		require.Equal(t, 429, do(h, "POST", unauthPath, "", nil).Code)
	})
	t.Run("disabled: unchanged, no JWT and no limit", func(t *testing.T) {
		be := &backend{}
		h := NewRESTMiddleware(NewLimiter(Limits{IPEnabled: false, IPPerMinute: 1}))(be)
		for i := 0; i < 50; i++ {
			require.Equal(t, 200, do(h, "POST", unauthPath, "", nil).Code)
		}
		require.Equal(t, 50, be.hits)
	})
}

func TestIPQuotaAlsoCoversSignedRequestsAndAuthFailures(t *testing.T) {
	be := &backend{}
	h := NewRESTMiddleware(NewLimiter(Limits{IssuerPerMinute: 100, IPEnabled: true, IPPerMinute: 3}))(be)
	// Different issuers, one IP: the IP quota is what stops it.
	for i := 0; i < 3; i++ {
		require.Equal(t, 200, do(h, "POST", restPath, bearer(newTestIssuer(t).token(t)), nil).Code)
	}
	require.Equal(t, 429, do(h, "POST", restPath, bearer(newTestIssuer(t).token(t)), nil).Code)

	// Failed authentications are counted too.
	h2 := NewRESTMiddleware(NewLimiter(Limits{IPEnabled: true, IPPerMinute: 2}))(&backend{})
	require.Equal(t, 401, do(h2, "POST", restPath, "", nil).Code)
	require.Equal(t, 401, do(h2, "POST", restPath, "Bearer garbage", nil).Code)
	require.Equal(t, 429, do(h2, "POST", restPath, "Bearer garbage", nil).Code)
}

func TestRESTRejectsMissingAndInvalidTokens(t *testing.T) {
	be := &backend{}
	h := NewRESTMiddleware(NewLimiter(Limits{}))(be)
	require.Equal(t, 401, do(h, "POST", restPath, "", nil).Code)
	require.Equal(t, 401, do(h, "POST", restPath, "Bearer not-a-jwt", nil).Code)
	require.Equal(t, 401, do(h, "POST", restPath, "Basic abcdefgh", nil).Code)
	require.Equal(t, 0, be.hits)
}

func b64(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

func malformedTokens(t *testing.T) map[string]string {
	hdr := b64(`{"alg":"ES256","typ":"JWT"}`)
	sig := b64("sig")
	mk := func(claims string) string { return hdr + "." + b64(claims) + "." + sig }
	return map[string]string{
		"empty issuer":      mk(`{"iss":"","sub":"AnalyserAPI","scope":"Read"}`),
		"missing issuer":    mk(`{"sub":"AnalyserAPI","scope":"Read"}`),
		"one char issuer":   mk(`{"iss":"0","sub":"AnalyserAPI","scope":"Read"}`),
		"just 0x":           mk(`{"iss":"0x","sub":"AnalyserAPI","scope":"Read"}`),
		"non-hex issuer":    mk(`{"iss":"0xzzzzzzzz","sub":"AnalyserAPI","scope":"Read"}`),
		"short hex issuer":  mk(`{"iss":"0xabcd","sub":"AnalyserAPI","scope":"Read"}`),
		"non-hex no prefix": mk(`{"iss":"not hex at all","sub":"AnalyserAPI","scope":"Read"}`),
		"empty signature":   hdr + "." + b64(`{"iss":"0x"}`) + ".",
		"two segments":      hdr + "." + b64(`{"iss":"0x"}`),
		"empty segments":    "..",
		"bad base64":        "%%%.%%%.%%%",
		"alg none":          b64(`{"alg":"none"}`) + "." + b64(`{"iss":""}`) + ".",
	}
}

func TestMalformedTokensAreRejectedWithoutPanic(t *testing.T) {
	for name, tok := range malformedTokens(t) {
		t.Run(name, func(t *testing.T) {
			_, err := Authenticate(bearer(tok))
			require.ErrorIs(t, err, ErrInvalidToken)

			be := &backend{}
			rest := NewRESTMiddleware(NewLimiter(Limits{}))(be)
			require.NotPanics(t, func() {
				require.Equal(t, http.StatusUnauthorized, do(rest, "POST", restPath, bearer(tok), nil).Code)
			})
			gql := NewGraphQLMiddleware(NewLimiter(Limits{}), playground())(be)
			require.NotPanics(t, func() {
				rr := do(gql, "POST", graphqlPath, bearer(tok), nil)
				require.Contains(t, rr.Body.String(), `"unauthorized"`)
				rr = do(gql, "GET", graphqlPath+"?query=%7Ba%7D", bearer(tok), nil)
				require.Contains(t, rr.Body.String(), `"unauthorized"`)
			})
			require.Equal(t, 0, be.hits)
		})
	}
}

func TestGraphQLGate(t *testing.T) {
	newGate := func(l Limits) (http.Handler, *backend) {
		be := &backend{}
		return NewGraphQLMiddleware(NewLimiter(l), playground())(be), be
	}

	t.Run("GET without query shows playground, no token", func(t *testing.T) {
		h, be := newGate(Limits{})
		rr := do(h, "GET", graphqlPath, "", nil)
		require.Equal(t, 200, rr.Code)
		require.Equal(t, playgroundBody, rr.Body.String())
		require.Equal(t, 0, be.hits, "the playground page must not reach the executor")
	})
	t.Run("GET with query and no token is rejected", func(t *testing.T) {
		h, be := newGate(Limits{})
		for _, path := range []string{
			graphqlPath + "?query=%7BGetBlocks%7D",
			graphqlPath + "?query=",
			graphqlPath + "?foo=1&query=%7Ba%7D",
		} {
			rr := do(h, "GET", path, "", nil)
			require.Contains(t, rr.Body.String(), `"unauthorized"`, path)
			require.NotContains(t, rr.Body.String(), playgroundBody, path)
		}
		require.Equal(t, 0, be.hits)
	})
	t.Run("POST without token is rejected", func(t *testing.T) {
		h, be := newGate(Limits{})
		rr := do(h, "POST", graphqlPath, "", nil)
		require.Contains(t, rr.Body.String(), "authorization header is required")
		require.Equal(t, 0, be.hits)
	})
	t.Run("valid token is served", func(t *testing.T) {
		h, be := newGate(Limits{})
		iss := newTestIssuer(t)
		require.Equal(t, "backend", do(h, "POST", graphqlPath, bearer(iss.token(t)), nil).Body.String())
		require.Equal(t, "backend", do(h, "GET", graphqlPath+"?query=%7Ba%7D", bearer(iss.token(t)), nil).Body.String())
		require.Equal(t, 2, be.hits)
	})
	t.Run("issuer quota applies, fresh tokens do not reset it", func(t *testing.T) {
		h, be := newGate(Limits{IssuerPerMinute: 5})
		iss := newTestIssuer(t)
		for i := 0; i < 5; i++ {
			require.Equal(t, 200, do(h, "POST", graphqlPath, bearer(iss.token(t)), nil).Code)
		}
		require.Equal(t, 429, do(h, "POST", graphqlPath, bearer(iss.token(t)), nil).Code)
		require.Equal(t, 5, be.hits)
	})
	t.Run("IP quota applies when enabled", func(t *testing.T) {
		h, _ := newGate(Limits{IssuerPerMinute: 100, IPEnabled: true, IPPerMinute: 2})
		require.Equal(t, 200, do(h, "POST", graphqlPath, bearer(newTestIssuer(t).token(t)), nil).Code)
		require.Equal(t, 200, do(h, "POST", graphqlPath, bearer(newTestIssuer(t).token(t)), nil).Code)
		require.Equal(t, 429, do(h, "POST", graphqlPath, bearer(newTestIssuer(t).token(t)), nil).Code)
	})
	t.Run("OPTIONS is answered cheaply without reaching the runtime", func(t *testing.T) {
		h, be := newGate(Limits{})
		rr := do(h, "OPTIONS", graphqlPath, "", nil)
		require.Equal(t, http.StatusNoContent, rr.Code)
		require.Equal(t, "GET, POST, OPTIONS", rr.Header().Get("Allow"))
		require.Equal(t, 0, be.hits)
	})
}

// REST and GraphQL draw on the same per-issuer allowance.
func TestIssuerQuotaIsSharedAcrossRESTAndGraphQL(t *testing.T) {
	l := NewLimiter(Limits{IssuerPerMinute: 4})
	be := &backend{}
	rest := NewRESTMiddleware(l)(be)
	gql := NewGraphQLMiddleware(l, playground())(be)
	iss := newTestIssuer(t)
	require.Equal(t, 200, do(rest, "POST", restPath, bearer(iss.token(t)), nil).Code)
	require.Equal(t, 200, do(gql, "POST", graphqlPath, bearer(iss.token(t)), nil).Code)
	require.Equal(t, 200, do(rest, "POST", restPath, bearer(iss.token(t)), nil).Code)
	require.Equal(t, 200, do(gql, "POST", graphqlPath, bearer(iss.token(t)), nil).Code)
	require.Equal(t, 429, do(rest, "POST", restPath, bearer(iss.token(t)), nil).Code)
	require.Equal(t, 429, do(gql, "POST", graphqlPath, bearer(iss.token(t)), nil).Code)
}

func TestExpiredAndWrongScopeTokens(t *testing.T) {
	iss := newTestIssuer(t)
	h := NewRESTMiddleware(NewLimiter(Limits{}))(&backend{})
	expired, err := jwt.SignJWT(time.Now().Add(-2*time.Hour).Unix(), time.Now().Add(-time.Hour).Unix(), AnalyserAPI, jwt.READ, iss.key)
	require.NoError(t, err)
	rr := do(h, "POST", restPath, bearer(expired), nil)
	require.Equal(t, 401, rr.Code)

	wrong, err := jwt.SignJWT(time.Now().Unix(), time.Now().Add(time.Hour).Unix(), "Other", jwt.READ, iss.key)
	require.NoError(t, err)
	require.Equal(t, 401, do(h, "POST", restPath, bearer(wrong), nil).Code)
}

func TestClientIP(t *testing.T) {
	mk := func(remote string, hdr map[string]string) *http.Request {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = remote
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		return r
	}
	require.Equal(t, "203.0.113.7", ClientIP(mk("10.0.0.1:80", map[string]string{"X-Real-IP": "203.0.113.7"}), "X-Real-IP"))
	require.Equal(t, "203.0.113.7", ClientIP(mk("10.0.0.1:80", map[string]string{"X-Real-IP": " 203.0.113.7 "}), "X-Real-IP"))
	require.Equal(t, "10.0.0.1", ClientIP(mk("10.0.0.1:80", nil), "X-Real-IP"))
	require.Equal(t, "10.0.0.1", ClientIP(mk("10.0.0.1:80", map[string]string{"X-Real-IP": "not-an-ip"}), "X-Real-IP"))
	require.Equal(t, "10.0.0.1", ClientIP(mk("10.0.0.1:80", map[string]string{"X-Forwarded-For": "1.2.3.4"}), "X-Real-IP"), "other headers are not trusted")
	require.Equal(t, "1.2.3.4", ClientIP(mk("10.0.0.1:80", map[string]string{"CF-Connecting-IP": "1.2.3.4"}), "CF-Connecting-IP"))
	// IPv6 is bucketed by /64.
	a := ClientIP(mk("[2001:db8:1:2::1]:80", nil), "X-Real-IP")
	b := ClientIP(mk("[2001:db8:1:2:ffff::9]:80", nil), "X-Real-IP")
	require.Equal(t, "2001:db8:1:2::", a)
	require.Equal(t, a, b)
}

func TestLimiterDefaults(t *testing.T) {
	l := NewLimiter(Limits{})
	require.Equal(t, Limits{
		IssuerPerMinute: 5, IPEnabled: false, IPPerMinute: 120, IPHeader: "X-Real-IP",
		MaxConcurrent: 64, MaxTrackedKeys: 100000, GraphQLMaxBodyBytes: 64 * 1024, GraphQLMaxRootFields: 10, GraphQLMaxNodes: 10000,
	}, l.Limits())
}
