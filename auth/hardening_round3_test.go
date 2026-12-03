package auth

import (
	"context"
	"fmt"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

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

// ---- GraphQL pre-execution analysis ------------------------------------------------

func cnt(q string) (int, error) {
	return countRootFields(context.Background(), q, "", 10, 10000)
}

// Fragments that fan out twice per level and end in a spread of an undefined
// fragment used to cost exponential time with no budget charged.
func fragmentBomb(depth int, tail string) string {
	var b strings.Builder
	b.WriteString("{ ...F0 }")
	for i := 0; i < depth; i++ {
		fmt.Fprintf(&b, " fragment F%d on Query { ...F%d ...F%d }", i, i+1, i+1)
	}
	fmt.Fprintf(&b, " fragment F%d on Query { %s }", depth, tail)
	return b.String()
}

func TestFieldlessFragmentBombIsRejectedQuickly(t *testing.T) {
	q := fragmentBomb(26, "...Missing")
	require.Less(t, len(q), 1100)
	start := time.Now()
	_, err := cnt(q)
	require.ErrorIs(t, err, errUnknownFragment)
	require.Less(t, time.Since(start), 50*time.Millisecond)

	// Same shape with a defined but empty-of-fields leaf: memoization keeps it linear.
	q = fragmentBomb(26, "... on Query { ...Leaf }") + " fragment Leaf on Query { ... on Query { ...Leaf2 } } fragment Leaf2 on Query { ... on Query { x: ActiveAccounts } }"
	start = time.Now()
	n, err := cnt(q)
	require.NoError(t, err)
	require.Greater(t, n, 10, "2^26 expansions saturate over the limit")
	require.Less(t, time.Since(start), 50*time.Millisecond)

	// Through the HTTP layer: 400 within milliseconds, nothing reaches the executor.
	h, be := gqlGate(Limits{IssuerPerMinute: 1000})
	req := httptest.NewRequest("POST", graphqlPath, strings.NewReader(fragmentBomb(26, "...Missing")))
	req.RemoteAddr = "192.0.2.1:1"
	req.Header.Set("Authorization", bearer(newTestIssuer(t).token(t)))
	rr := httptest.NewRecorder()
	start = time.Now()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusBadRequest, rr.Code)
	require.Equal(t, 0, be.hits)
	require.Less(t, time.Since(start), 200*time.Millisecond)
}

func TestUndefinedFragmentIsRejected(t *testing.T) {
	for name, q := range map[string]string{
		"top level":     `{ ...Nope }`,
		"nested":        `{ ...A } fragment A on Query { ...Nope }`,
		"inline nested": `{ ... on Query { ...Nope } }`,
	} {
		_, err := cnt(q)
		require.ErrorIs(t, err, errUnknownFragment, name)
	}
	_, err := cnt(`{ ...A } fragment A on Query { x: ActiveAccounts }`)
	require.NoError(t, err)
}

func TestVisitBudgetCountsEverySelectionKind(t *testing.T) {
	// Selections that are neither fields nor expensive: 6 spreads of one
	// fragment and 6 inline fragments, with a budget of 10 visits.
	spreads := "{" + strings.Repeat(" ...A", 6) + strings.Repeat(" ... on Query { x: A }", 6) + "} fragment A on Query { y: B }"
	_, err := countRootFields(context.Background(), spreads, "", 1000, 10)
	require.ErrorIs(t, err, errTooComplex)
	_, err = countRootFields(context.Background(), spreads, "", 1000, 100)
	require.NoError(t, err)

	// Inline fragments with no fields at all are charged too.
	empty := "{" + strings.Repeat(" ... on Query { ... on Query { ...A } }", 30) + "} fragment A on Query { ... on Query { x: A } }"
	_, err = countRootFields(context.Background(), empty, "", 1000, 50)
	require.ErrorIs(t, err, errTooComplex)
}

func TestFragmentCyclesAndDeepNestingRejected(t *testing.T) {
	_, err := cnt(`{ ...A } fragment A on Query { ...B } fragment B on Query { ...A }`)
	require.ErrorIs(t, err, errCyclicFragment)
	_, err = cnt(`{ ...A } fragment A on Query { ...A }`)
	require.ErrorIs(t, err, errCyclicFragment)
	deep := "{" + strings.Repeat("... on Query {", 100) + "x: A" + strings.Repeat("}", 100) + "}"
	_, err = cnt(deep)
	require.ErrorIs(t, err, errTooComplex)
}

func TestFragmentCountsAreMemoized(t *testing.T) {
	// The fragment is spread 1000 times. Analysed once and reused, that is 1001
	// visits; expanded every time it would be 2000, which exceeds the budget.
	q := "{" + strings.Repeat(" ...A", 1000) + "} fragment A on Query { x: A }"
	n, err := countRootFields(context.Background(), q, "", 100000, 1100)
	require.NoError(t, err)
	require.Equal(t, 1000, n)
}

func TestCancelledContextStopsTheAnalysis(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	q := "{" + strings.Repeat(" ... on Query { ... on Query { x: A } }", 400) + "}"
	_, err := countRootFields(ctx, q, "", 100000, 100000)
	require.ErrorIs(t, err, context.Canceled)
}

// ---- syntax-error cost --------------------------------------------------------------

func allocatedBy(f func()) uint64 {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestSyntaxErrorsAreCheap(t *testing.T) {
	// A few MiB at most; the unmitigated parser allocated GiBs for these inputs.
	// The race detector inflates allocation counts, so allow more headroom there.
	budget := 4 << 20
	if raceEnabled {
		budget = 32 << 20
	}
	long := strings.Repeat("a", 60000)
	name512 := strings.Repeat("a", maxNameLen)
	cases := map[string]string{
		"error after a 512-char name":       "query " + name512 + " {",
		"512-char names then junk":          "{ " + strings.Repeat(name512+" ", 100) + ") }",
		"8KiB string then error":            `{ a(x: "` + strings.Repeat("s", maxStringLen-12) + `") ) }`,
		"many 8KiB strings then error":      "{ a(" + strings.Repeat(`x: "`+strings.Repeat("s", maxStringLen-12)+`" `, 6) + ") ) }",
		"error after a long operation name": "query " + long + " {",
		"long name, empty selection set":    "query " + long + " { }",
		"long name then junk":               "query " + long + " ) ) )",
		"long field then bad token":         "{ " + long + " : : }",
		"long string then error":            `{ a(x: "` + strings.Repeat("s", 59000) + `") ) }`,
		"unterminated string":               `{ a(x: "` + strings.Repeat("s", 59000),
		"bad escape deep in string":         `{ a(x: "` + strings.Repeat("s", 59000) + `\q") }`,
		"invalid character late":            "{ " + strings.Repeat("a ", 20000) + " % }",
		"number then letters":               "{ a(x: " + strings.Repeat("1", 50000) + "z) }",
	}
	for name, q := range cases {
		t.Run(name, func(t *testing.T) {
			var err error
			start := time.Now()
			alloc := allocatedBy(func() { _, err = cnt(q) })
			require.Error(t, err)
			require.Less(t, alloc, uint64(budget), "allocated %d bytes", alloc)
			require.Less(t, time.Since(start), 500*time.Millisecond)
		})
	}
}

func TestTokenSizeLimits(t *testing.T) {
	ok := func(q string) {
		_, err := countRootFields(context.Background(), q, "", 1000, 10000)
		require.NoError(t, err)
	}
	bad := func(q string) {
		_, err := countRootFields(context.Background(), q, "", 1000, 10000)
		require.Error(t, err)
	}
	ok("query " + strings.Repeat("a", maxNameLen) + " { x: A }")
	bad("query " + strings.Repeat("a", maxNameLen+1) + " { x: A }")
	bad("query " + strings.Repeat("a", 60000) + " { x: A }")
	ok(`{ a(x: "` + strings.Repeat("s", maxStringLen-2) + `") }`)
	bad(`{ a(x: "` + strings.Repeat("s", maxStringLen-1) + `") }`)
	ok("{ a(x: " + strings.Repeat("1", maxNumberLen) + ") }")
	bad("{ a(x: " + strings.Repeat("1", maxNumberLen+1) + ") }")
}

// A document made of tens of thousands of tokens costs memory in proportion to
// its size whether or not it is valid; it must not cost more than that.
func TestTokenHeavyDocumentsCostLinearly(t *testing.T) {
	for name, q := range map[string]string{
		"many tokens one line, bad end": "{" + strings.Repeat("a ", 30000) + ")",
		"unbalanced close":              strings.Repeat("{", 30000) + strings.Repeat("}", 30001),
		"many tokens, valid":            "{" + strings.Repeat("a ", 30000) + "}",
	} {
		t.Run(name, func(t *testing.T) {
			alloc := allocatedBy(func() { _, _ = cnt(q) })
			limit := uint64(400 * len(q)) // generous per-byte allowance; the unmitigated error path was ~90,000 per byte
			if raceEnabled {
				limit *= 4
			}
			require.Less(t, alloc, limit, "allocated %d bytes for %d bytes of input", alloc, len(q))
		})
	}
}

func TestValidLongQueriesAreStillAccepted(t *testing.T) {
	for name, q := range map[string]string{
		"long operation name":        "query " + strings.Repeat("a", maxNameLen) + " { x: A }",
		"many 512-char names":        "{" + strings.Repeat(" "+strings.Repeat("n", 512), 60) + " }",
		"single-line minified query": "{" + strings.Repeat("a(x:1,y:\"s\"){b}", 1) + "}",
		"many arguments on one line": "{ a(" + strings.Repeat("k: 1, ", 3000) + ") }",
		"comments and commas":        "# c\n{ a , b # trailing\n }",
		"block string":               "{ a(x: \"\"\"line1\nline2 \\\"\"\" q\"\"\") }",
		"unicode in string":          `{ a(x: "héllo \u00e9 ✓") }`,
		"numbers":                    "{ a(x: -1.5e+10, y: 0, z: 12) }",
		"variables and directives":   `query Q($a: Int = 1, $b: [String!]!) @d { a(x: $a) @include(if: true) }`,
		"spread and inline":          "{ ...F ... on Query { b } } fragment F on Query { a }",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := countRootFields(context.Background(), q, "", 100000, 100000)
			require.NoError(t, err)
		})
	}
}

// What the normalized document means must not change: same root-field counts as
// the unprocessed document would have.
func TestNormalizationPreservesMeaning(t *testing.T) {
	q := "query Q { a: ActiveAccounts(count: 1) { x } " + strings.Repeat("b: B ", 40) + "... on Query { c: C } }"
	n, err := countRootFields(context.Background(), q, "", 1000, 10000)
	require.NoError(t, err)
	require.Equal(t, 42, n)
	norm, err := normalizeSource(q)
	require.NoError(t, err)
	for _, line := range strings.Split(norm, "\n") {
		require.LessOrEqual(t, len(line), maxLineCol+1)
	}
}

// The pre-check must accept and reject exactly what the executor's own parser
// would (for documents small enough that the executor's parser is cheap).
func TestNormalizationAgreesWithParser(t *testing.T) {
	corpus := []string{
		`{ a }`, `{ a b c }`, `{a(x:1)}`, `{ a(x: -1) }`, `{ a(x: 1.5e3) }`, `{ a(x: 1E-3) }`, `{ a(x: 0) }`,
		`{ a(x: 01) }`, `{ a(x: 1.) }`, `{ a(x: .5) }`, `{ a(x: 1a) }`, `{ a(x: --1) }`, `{ a(x: 1.2.3) }`,
		`{ a(x: "s") }`, `{ a(x: "a\"b") }`, `{ a(x: "a\qb") }`, `{ a(x: "é") }`, `{ a(x: "\u00g9") }`,
		`{ a(x: "unterminated) }`, "{ a(x: \"line\nbreak\") }", `{ a(x: """block""") }`, "{ a(x: \"\"\"a\nb\"\"\") }",
		`{ a(x: """unterminated) }`, `{ a(x: """a \""" b""") }`, `{ a(x: "") }`, `{ a(x: """""") }`,
		`query Q($v: Int = 1) { a(x: $v) }`, `query ($v: [Int!]!) { a }`, `{ a @include(if: true) }`, `{ ...F } fragment F on T { a }`,
		`{ ... on T { a } }`, `{ ... { a } }`, `{ a: b }`, `{ a: b: c }`, `{ a(x: [1,2,3]) }`, `{ a(x: {k: 1, j: "v"}) }`,
		`{ a(x: true, y: null, z: ENUM) }`, "# comment\n{ a }", "{ a # trailing\n b }", "{ a ,, b }", "\ufeff{ a }", `{ a % }`,
		`{ a ` + "\x00" + ` }`, `{ a & b }`, `{ a | b }`, `type T { a: Int }`, `{ a(`, `{`, `}`, ``, `{ a(x: 1) `, `query`, `{ ..a }`,
		`{ a(x: "tab	ok") }`, "{ a(x: \"\x01\") }", `{ a(x: "é") }`, `{ é }`, `{ _a1 }`, `{ 1a }`, `subscription { a }`, `mutation { a }`,
	}
	for _, q := range corpus {
		_, rawErr := parseOnly(q)
		_, normErr := parseNormalized(q)
		require.Equal(t, rawErr != nil, normErr != nil, "disagreement on %q: raw=%v normalized=%v", q, rawErr, normErr)
	}
}

func parseOnly(q string) (*ast.Document, error) {
	return parser.Parse(parser.ParseParams{Source: q, Options: parser.ParseOptions{NoLocation: true, NoSource: true}})
}

func parseNormalized(q string) (*ast.Document, error) {
	n, err := normalizeSource(q)
	if err != nil {
		return nil, err
	}
	return parseOnly(n)
}
