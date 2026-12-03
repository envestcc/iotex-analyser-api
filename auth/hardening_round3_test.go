package auth

import (
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/iotexproject/iotex-antenna-go/v2/jwt"
	"github.com/stretchr/testify/require"
)

// ---- bounded counter: live windows are never evicted ------------------------------

func TestCounterTableIsBounded(t *testing.T) {
	c := newBoundedCounter(100)
	c.Config(1, time.Minute)
	w := time.Now().Truncate(time.Minute)
	for i := 0; i < 10000; i++ {
		require.NoError(t, c.Increment(fmt.Sprintf("issuer:%d", i), w))
		require.LessOrEqual(t, c.len(), 100)
	}
	require.Equal(t, 100, c.len())
}

// The scenario from the review: A is over its quota, other identities arrive,
// A must still be limited.
func TestLimitedIdentityStaysLimitedWhenOthersArrive(t *testing.T) {
	l := NewLimiter(Limits{IssuerPerMinute: 1, MaxTrackedKeys: 2, MaxConcurrent: -1})
	be := &backend{}
	h := NewRESTMiddleware(l)(be)
	a := bearer(newTestIssuer(t).token(t))
	require.Equal(t, 200, do(h, "POST", restPath, a, nil).Code)
	require.Equal(t, 429, do(h, "POST", restPath, a, nil).Code)

	for i := 0; i < 5; i++ { // B fills the table; C, D, ... overflow
		do(h, "POST", restPath, bearer(newTestIssuer(t).token(t)), nil)
		require.Equal(t, 429, do(h, "POST", restPath, a, nil).Code, "A is still limited after %d other identities", i+1)
	}
}

func TestOverflowKeysShareOneQuota(t *testing.T) {
	l := NewLimiter(Limits{IssuerPerMinute: 2, MaxTrackedKeys: 2, MaxConcurrent: -1})
	h := NewRESTMiddleware(l)(&backend{})
	for i := 0; i < 2; i++ { // two tracked identities
		require.Equal(t, 200, do(h, "POST", restPath, bearer(newTestIssuer(t).token(t)), nil).Code)
	}
	// Untracked identities share one quota of 2 per window, whoever they are.
	codes := []int{}
	for i := 0; i < 6; i++ {
		codes = append(codes, do(h, "POST", restPath, bearer(newTestIssuer(t).token(t)), nil).Code)
	}
	require.Equal(t, []int{200, 200, 429, 429, 429, 429}, codes)
}

func TestTrackedIdentitiesKeepTheirOwnQuotaWhenTableIsFull(t *testing.T) {
	l := NewLimiter(Limits{IssuerPerMinute: 3, MaxTrackedKeys: 2, MaxConcurrent: -1})
	h := NewRESTMiddleware(l)(&backend{})
	a, b := newTestIssuer(t), newTestIssuer(t)
	require.Equal(t, 200, do(h, "POST", restPath, bearer(a.token(t)), nil).Code)
	require.Equal(t, 200, do(h, "POST", restPath, bearer(b.token(t)), nil).Code)
	// Saturate the overflow bucket.
	for i := 0; i < 5; i++ {
		do(h, "POST", restPath, bearer(newTestIssuer(t).token(t)), nil)
	}
	// A and B still have their own remaining allowance, independent of overflow.
	require.Equal(t, 200, do(h, "POST", restPath, bearer(a.token(t)), nil).Code)
	require.Equal(t, 200, do(h, "POST", restPath, bearer(a.token(t)), nil).Code)
	require.Equal(t, 429, do(h, "POST", restPath, bearer(a.token(t)), nil).Code)
	require.Equal(t, 200, do(h, "POST", restPath, bearer(b.token(t)), nil).Code)
}

func TestCounterAcrossWindows(t *testing.T) {
	c := newBoundedCounter(2)
	c.Config(1, time.Minute)
	w0 := time.Now().Truncate(time.Minute)
	w1, w2, w3 := w0.Add(time.Minute), w0.Add(2*time.Minute), w0.Add(3*time.Minute)

	require.NoError(t, c.Increment("hot", w0))
	require.NoError(t, c.Increment("hot", w0))
	cur, prev, _ := c.Get("hot", w1, w0)
	require.Equal(t, 0, cur)
	require.Equal(t, 2, prev, "the previous window still counts")

	// Roll into w1; both windows are now held.
	require.NoError(t, c.Increment("hot", w1))
	cur, prev, _ = c.Get("hot", w1, w0)
	require.Equal(t, 1, cur)
	require.Equal(t, 2, prev)

	// Other keys arriving (even enough to fill the table) do not disturb them.
	require.NoError(t, c.Increment("b", w1))
	for i := 0; i < 10; i++ {
		require.NoError(t, c.Increment(fmt.Sprintf("x%d", i), w1))
	}
	cur, prev, _ = c.Get("hot", w1, w0)
	require.Equal(t, 1, cur)
	require.Equal(t, 2, prev, "a live identity is not reset by capacity pressure")

	// Two windows later everything has expired: the table frees up and new keys
	// are tracked exactly again.
	require.NoError(t, c.Increment("fresh", w3))
	cur, prev, _ = c.Get("fresh", w3, w2)
	require.Equal(t, 1, cur)
	require.Equal(t, 0, prev)
	cur, prev, _ = c.Get("hot", w3, w2)
	require.Equal(t, 0, cur)
	require.Equal(t, 0, prev, "expired windows no longer count")
	require.LessOrEqual(t, c.len(), 2)
}

func TestExpiredEntriesAreSweptBeforeOverflowing(t *testing.T) {
	c := newBoundedCounter(1)
	c.Config(1, time.Minute)
	w0 := time.Now().Truncate(time.Minute)
	w2 := w0.Add(2 * time.Minute)
	require.NoError(t, c.Increment("a", w0))
	require.NoError(t, c.Increment("b", w0)) // table full of live entries: overflow
	cur, _, _ := c.Get("b", w0, w0.Add(-time.Minute))
	require.Equal(t, 1, cur, "b is counted in the overflow bucket")
	// Two windows later "a" is expired, so "c" is tracked on its own.
	require.NoError(t, c.Increment("c", w2))
	require.Equal(t, 1, c.len())
	cur, _, _ = c.Get("c", w2, w2.Add(-time.Minute))
	require.Equal(t, 1, cur)
	cur, prev, _ := c.Get("b", w2, w2.Add(-time.Minute))
	require.Equal(t, 0, cur+prev, "the overflow bucket expired too")
}

func TestExistingIdentityStaysLimitedUnderConcurrentKeyRotation(t *testing.T) {
	l := NewLimiter(Limits{IssuerPerMinute: 1, MaxTrackedKeys: 8, MaxConcurrent: -1})
	h := NewRESTMiddleware(l)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	a := newTestIssuer(t)
	require.Equal(t, 200, do(h, "POST", restPath, bearer(a.token(t)), nil).Code)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	var mu sync.Mutex
	violations := 0
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() { // rotate through fresh identities as fast as possible
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					iss := newTestIssuerRaw()
					do(h, "POST", restPath, bearer(iss.tokenRaw()), nil)
				}
			}
		}()
	}
	for i := 0; i < 200; i++ { // A keeps asking while the table churns
		if do(h, "POST", restPath, bearer(a.tokenRaw()), nil).Code == 200 {
			mu.Lock()
			violations++
			mu.Unlock()
		}
	}
	close(stop)
	wg.Wait()
	require.Zero(t, violations, "the identity that exhausted its quota was re-admitted")
}

// ---- unauthenticated endpoints and whitelisted issuers --------------------------------

func whitelistedIssuer(t *testing.T) (*testIssuer, func()) {
	iss := newTestIssuer(t)
	orig := whitelistID
	whitelistID = append(append([]string{}, orig...), iss.addr)
	return iss, func() { whitelistID = orig }
}

func TestWhitelistedTokenBypassesLimitsOnUnauthenticatedEndpoints(t *testing.T) {
	iss, restore := whitelistedIssuer(t)
	defer restore()
	for _, path := range []string{
		"/api.StakingService.VoteByHeight",
		"/api.StakingService.BucketByID",
		"/api.AccountService.Erc20TokenBalanceByHeight",
	} {
		t.Run(path, func(t *testing.T) {
			// IP quota of 1, already used by an anonymous call.
			l := NewLimiter(Limits{IPEnabled: true, IPPerMinute: 1, MaxConcurrent: 1})
			be := &backend{}
			h := NewRESTMiddleware(l)(be)
			require.Equal(t, 200, do(h, "POST", path, "", nil).Code)
			require.Equal(t, 429, do(h, "POST", path, "", nil).Code, "anonymous is limited")
			// Concurrency cap exhausted as well.
			l.sem <- struct{}{}
			for i := 0; i < 5; i++ {
				require.Equal(t, 200, do(h, "POST", path, bearer(iss.token(t)), nil).Code, "whitelisted request %d", i)
			}
			require.Contains(t, []int{http.StatusTooManyRequests, http.StatusServiceUnavailable},
				do(h, "POST", path, bearer(newTestIssuer(t).token(t)), nil).Code,
				"another issuer is still limited")
		})
	}
}

func TestWhitelistedTokenOnUnauthenticatedEndpointSeesClaims(t *testing.T) {
	iss, restore := whitelistedIssuer(t)
	defer restore()
	var seen *Claims
	h := NewRESTMiddleware(NewLimiter(Limits{}))(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen, _ = r.Context().Value(TokenCtxKey).(*Claims)
	}))
	require.Equal(t, 200, do(h, "POST", unauthPath, bearer(iss.token(t)), nil).Code)
	require.NotNil(t, seen)
	require.Equal(t, iss.addr, seen.Address)
}

func TestOtherCallersOnUnauthenticatedEndpointsStayAnonymous(t *testing.T) {
	expired := func(i *testIssuer) string {
		tok, err := jwt.SignJWT(time.Now().Add(-2*time.Hour).Unix(), time.Now().Add(-time.Hour).Unix(), AnalyserAPI, jwt.READ, i.key)
		require.NoError(t, err)
		return tok
	}
	wl, restore := whitelistedIssuer(t) // whitelisted, but the token below is expired
	defer restore()
	for name, authz := range map[string]string{
		"no token":                  "",
		"other issuer":              bearer(newTestIssuer(t).token(t)),
		"garbage":                   "Bearer not-a-jwt",
		"malformed (empty issuer)":  bearer(malformedTokens(t)["empty issuer"]),
		"wrong scheme":              "Basic abcdefgh",
		"expired whitelisted token": bearer(expired(wl)),
	} {
		t.Run(name, func(t *testing.T) {
			// Per-IP quota applies and the response is never a 401.
			l := NewLimiter(Limits{IPEnabled: true, IPPerMinute: 2, MaxConcurrent: -1})
			be := &backend{}
			h := NewRESTMiddleware(l)(be)
			require.Equal(t, 200, do(h, "POST", unauthPath, authz, nil).Code)
			require.Equal(t, 200, do(h, "POST", unauthPath, authz, nil).Code)
			require.Equal(t, 429, do(h, "POST", unauthPath, authz, nil).Code)
			require.Equal(t, 2, be.hits)

			// Concurrency cap applies too.
			l = NewLimiter(Limits{MaxConcurrent: 1})
			l.sem <- struct{}{}
			h = NewRESTMiddleware(l)(&backend{})
			require.Equal(t, http.StatusServiceUnavailable, do(h, "POST", unauthPath, authz, nil).Code)
		})
	}
}
