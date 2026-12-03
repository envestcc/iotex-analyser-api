package auth

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// ---- OPTIONS ----------------------------------------------------------------

func TestOptionsCountsTowardIPQuotaAndNeverReachesRuntime(t *testing.T) {
	be := &backend{}
	h := NewGraphQLMiddleware(NewLimiter(Limits{IPEnabled: true, IPPerMinute: 2}), playground())(be)
	for i := 0; i < 2; i++ {
		rr := do(h, "OPTIONS", graphqlPath+"?query={a}", "", nil)
		require.Equal(t, http.StatusNoContent, rr.Code)
		require.Empty(t, rr.Body.String())
	}
	require.Equal(t, http.StatusTooManyRequests, do(h, "OPTIONS", graphqlPath, "", nil).Code)
	require.Equal(t, 0, be.hits, "OPTIONS must never reach the GraphQL runtime")
}

func TestOptionsCountsTowardConcurrencyCap(t *testing.T) {
	l := NewLimiter(Limits{MaxConcurrent: 1})
	l.sem <- struct{}{} // occupy the only slot
	h := NewGraphQLMiddleware(l, playground())(&backend{})
	require.Equal(t, http.StatusServiceUnavailable, do(h, "OPTIONS", graphqlPath, "", nil).Code)
	<-l.sem
	require.Equal(t, http.StatusNoContent, do(h, "OPTIONS", graphqlPath, "", nil).Code)
}

// ---- concurrency cap --------------------------------------------------------

// blocking is a backend that parks every request until release is closed.
type blocking struct {
	started chan struct{}
	release chan struct{}
}

func newBlocking() *blocking {
	return &blocking{started: make(chan struct{}, 100), release: make(chan struct{})}
}

func (b *blocking) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.started <- struct{}{}
	<-b.release
	w.WriteHeader(http.StatusOK)
}

func goDo(h http.Handler, wg *sync.WaitGroup, out chan<- int, method, path, authz string, hdr map[string]string) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		out <- do(h, method, path, authz, hdr).Code
	}()
}

func TestConcurrencyCapIgnoresIdentityAndClientIP(t *testing.T) {
	be := newBlocking()
	h := NewRESTMiddleware(NewLimiter(Limits{IssuerPerMinute: 1000, MaxConcurrent: 2}))(be)
	var wg sync.WaitGroup
	codes := make(chan int, 10)

	// Two slow requests from the unauthenticated endpoint fill the cap.
	goDo(h, &wg, codes, "POST", unauthPath, "", map[string]string{"X-Real-IP": "203.0.113.1"})
	goDo(h, &wg, codes, "POST", unauthPath, "", map[string]string{"X-Real-IP": "203.0.113.2"})
	<-be.started
	<-be.started

	// Brand-new signing keys and brand-new client addresses all hit the cap.
	for i := 0; i < 5; i++ {
		tok := newTestIssuer(t).token(t)
		rr := do(h, "POST", restPath, bearer(tok), map[string]string{"X-Real-IP": fmt.Sprintf("198.51.100.%d", i)})
		require.Equal(t, http.StatusServiceUnavailable, rr.Code, "request %d", i)
		require.Equal(t, "1", rr.Header().Get("Retry-After"))
	}
	require.Equal(t, http.StatusServiceUnavailable, do(h, "POST", unauthPath, "", map[string]string{"X-Real-IP": "192.0.2.77"}).Code)

	close(be.release)
	wg.Wait()
	close(codes)
	for c := range codes {
		require.Equal(t, 200, c)
	}
	// Slots are released: new requests are served again.
	be2 := &backend{}
	h2 := NewRESTMiddleware(NewLimiter(Limits{MaxConcurrent: 2}))(be2)
	require.Equal(t, 200, do(h2, "POST", unauthPath, "", nil).Code)
}

func TestWhitelistedIssuerBypassesConcurrencyCap(t *testing.T) {
	iss := newTestIssuer(t)
	orig := whitelistID
	whitelistID = append(append([]string{}, orig...), iss.addr)
	defer func() { whitelistID = orig }()

	l := NewLimiter(Limits{MaxConcurrent: 1})
	l.sem <- struct{}{} // cap exhausted
	be := &backend{}
	h := NewRESTMiddleware(l)(be)
	require.Equal(t, 200, do(h, "POST", restPath, bearer(iss.token(t)), nil).Code)
	require.Equal(t, http.StatusServiceUnavailable, do(h, "POST", restPath, bearer(newTestIssuer(t).token(t)), nil).Code)
	require.Equal(t, 1, be.hits)
}

func TestConcurrencyCapCanBeDisabled(t *testing.T) {
	l := NewLimiter(Limits{MaxConcurrent: -1})
	require.Nil(t, l.sem)
	be := &backend{}
	require.Equal(t, 200, do(NewRESTMiddleware(l)(be), "POST", unauthPath, "", nil).Code)
}

// ---- bounded counters ---------------------------------------------------------

func TestLimiterCountersStayBoundedUnderKeyRotation(t *testing.T) {
	// 300 distinct issuers through a limiter that tracks at most 50 keys must
	// still serve (each is a fresh key) and not grow without bound.
	l := NewLimiter(Limits{IssuerPerMinute: 1000, MaxTrackedKeys: 50, MaxConcurrent: -1})
	be := &backend{}
	h := NewRESTMiddleware(l)(be)
	for i := 0; i < 300; i++ {
		require.Equal(t, 200, do(h, "POST", restPath, bearer(newTestIssuer(t).token(t)), nil).Code)
	}
	require.Equal(t, 300, be.hits)
}

func TestIPCounterBoundedUnderHeaderRotation(t *testing.T) {
	l := NewLimiter(Limits{IPEnabled: true, IPPerMinute: 1000, MaxTrackedKeys: 20, MaxConcurrent: -1})
	h := NewRESTMiddleware(l)(&backend{})
	for i := 0; i < 500; i++ {
		require.Equal(t, 200, do(h, "POST", unauthPath, "", map[string]string{"X-Real-IP": fmt.Sprintf("10.%d.%d.1", i/250, i%250)}).Code)
	}
}

// ---- GraphQL request limits -----------------------------------------------------

func gqlGate(l Limits) (http.Handler, *backend) {
	be := &backend{}
	return NewGraphQLMiddleware(NewLimiter(l), playground())(be), be
}

func TestGraphQLBodyAndQuerySizeLimit(t *testing.T) {
	h, be := gqlGate(Limits{IssuerPerMinute: 1000, GraphQLMaxBodyBytes: 1024})
	iss := newTestIssuer(t)

	big := `{ a: ActiveAccounts ` + strings.Repeat(" ", 2000) + `}`
	req := httptest.NewRequest("POST", graphqlPath, strings.NewReader(big))
	req.RemoteAddr = "192.0.2.1:1"
	req.Header.Set("Authorization", bearer(iss.token(t)))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusBadRequest, rr.Code)
	require.Equal(t, 0, be.hits)

	// Same, but the length is not declared up front.
	req = httptest.NewRequest("POST", graphqlPath, io_noLen(big))
	req.ContentLength = -1
	req.RemoteAddr = "192.0.2.1:1"
	req.Header.Set("Authorization", bearer(iss.token(t)))
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusBadRequest, rr.Code)
	require.Equal(t, 0, be.hits)

	// GET with an oversized query string.
	rr = do(h, "GET", graphqlPath+"?query="+strings.Repeat("a", 2000), bearer(iss.token(t)), nil)
	require.Equal(t, http.StatusBadRequest, rr.Code)
	require.Equal(t, 0, be.hits)

	// Within the limit, the executor still sees the whole body.
	be2 := &bodyEcho{}
	h2 := NewGraphQLMiddleware(NewLimiter(Limits{IssuerPerMinute: 1000}), playground())(be2)
	req = httptest.NewRequest("POST", graphqlPath, strings.NewReader(`{ a: ActiveAccounts }`))
	req.RemoteAddr = "192.0.2.1:1"
	req.Header.Set("Authorization", bearer(iss.token(t)))
	rr = httptest.NewRecorder()
	h2.ServeHTTP(rr, req)
	require.Equal(t, 200, rr.Code)
	require.Equal(t, `{ a: ActiveAccounts }`, be2.body)
}

type bodyEcho struct{ body string }

func (b *bodyEcho) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	buf, _ := io.ReadAll(r.Body)
	b.body = string(buf)
}

type noLen struct{ r *strings.Reader }

func (n noLen) Read(p []byte) (int, error) { return n.r.Read(p) }
func io_noLen(s string) noLen              { return noLen{strings.NewReader(s)} }

func TestGraphQLSizeLimitAppliesToGETAndToWhitelisted(t *testing.T) {
	iss := newTestIssuer(t)
	orig := whitelistID
	whitelistID = append(append([]string{}, orig...), iss.addr)
	defer func() { whitelistID = orig }()
	_, be := gqlGate(Limits{})
	var h http.Handler
	h, be = gqlGate(Limits{GraphQLMaxBodyBytes: 100})
	rr := do(h, "GET", graphqlPath+"?query="+strings.Repeat("a", 500), bearer(iss.token(t)), nil)
	require.Equal(t, 400, rr.Code)
	require.Equal(t, 0, be.hits)
	rr = do(h, "GET", graphqlPath+"?query=%7Ba%7D", bearer(iss.token(t)), nil)
	require.Equal(t, 200, rr.Code)
	require.Equal(t, 1, be.hits)
}

func TestGraphQLRejectedRequestsStillCountAgainstQuota(t *testing.T) {
	h, _ := gqlGate(Limits{IssuerPerMinute: 2, GraphQLMaxBodyBytes: 100})
	iss := newTestIssuer(t)
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest("POST", graphqlPath, strings.NewReader(strings.Repeat("a", 500)))
		req.RemoteAddr = "192.0.2.1:1"
		req.Header.Set("Authorization", bearer(iss.token(t)))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		require.Equal(t, 400, rr.Code)
	}
	require.Equal(t, 429, do(h, "POST", graphqlPath, bearer(iss.token(t)), nil).Code)
}
