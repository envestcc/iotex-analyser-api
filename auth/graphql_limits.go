package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
)

const maxFragmentDepth = 32

// checkGraphQLRequest rejects, before anything is executed, a request whose
// body is too large, whose query does not parse, or whose operation selects
// more root fields than allowed. Every root field is a separate backend call
// that costs one request's worth of work, and an alias or a fragment spread is
// just another way to ask for the same field again, so aliases count and
// fragments are expanded before counting.
//
// It reports whether the request may proceed; otherwise a 400 has already been
// written. The request body is restored for the executor.
func (l *Limiter) checkGraphQLRequest(w http.ResponseWriter, r *http.Request) bool {
	maxBytes := l.limits.GraphQLMaxBodyBytes
	var raw []byte
	if r.Method == http.MethodGet {
		if int64(len(r.URL.RawQuery)) > maxBytes {
			badGraphQLRequest(w, "request too large")
			return false
		}
		raw = []byte(r.URL.Query().Get("query"))
	} else {
		if r.ContentLength > maxBytes {
			badGraphQLRequest(w, "request too large")
			return false
		}
		var err error
		raw, err = io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
		if err != nil {
			badGraphQLRequest(w, "malformed request body")
			return false
		}
		if int64(len(raw)) > maxBytes {
			badGraphQLRequest(w, "request too large")
			return false
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
	}

	// Mirror how the executor reads the request: a JSON object with a "query"
	// member, or else the whole payload is the query text.
	var req struct {
		Query         string `json:"query"`
		OperationName string `json:"operationName"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		req.Query, req.OperationName = string(raw), ""
	}

	n, err := countRootFields(r.Context(), req.Query, req.OperationName, l.limits.GraphQLMaxRootFields, l.limits.GraphQLMaxNodes)
	switch {
	case err == nil && n <= l.limits.GraphQLMaxRootFields:
		return true
	case err == nil:
		badGraphQLRequest(w, "query selects too many fields")
	case errors.Is(err, errTooComplex):
		badGraphQLRequest(w, "query is too complex")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		badGraphQLRequest(w, "request canceled")
	default:
		badGraphQLRequest(w, "invalid query")
	}
	return false
}

func badGraphQLRequest(w http.ResponseWriter, msg string) {
	body, _ := json.Marshal(map[string]interface{}{
		"errors": []map[string]interface{}{{
			"message":    msg,
			"extensions": map[string]string{"code": "BAD_REQUEST"},
		}},
	})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	w.Write(body) // nolint: errcheck
}

var (
	errNoOperation     = errors.New("no operation to execute")
	errUnknownFragment = errors.New("unknown fragment")
	errCyclicFragment  = errors.New("fragment cycle")
	errTooComplex      = errors.New("query is too complex")
)

// maxNesting bounds how deeply inline fragments and fragment spreads may nest
// at the root of an operation.
const maxNesting = 32

// countRootFields returns how many root fields the operation selects, with
// fragments expanded, or an error when the document is not acceptable: it does
// not parse, spreads an undefined fragment, has a fragment cycle, selects no
// operation, or is too large to analyse within maxNodes visited selections.
// When operationName is empty every operation in the document is considered
// and the largest count wins.
//
// The cost is linear in the size of the document. Each fragment is analysed
// once and its field count reused wherever it is spread (so a document in which
// every fragment spreads the next one twice costs the same as one that spreads
// it once), counts saturate just above limit, and every selection visited,
// whatever its kind, is charged against maxNodes. ctx is checked while walking.
func countRootFields(ctx context.Context, query, operationName string, limit, maxNodes int) (int, error) {
	// Syntax errors are reported by the GraphQL parser together with a rendering
	// of the offending source line whose cost grows with the square of the
	// column. Feeding it a document whose lines are all short (and whose lexical
	// errors have already been ruled out) keeps that cost bounded without
	// changing what the document means.
	normalized, err := normalizeSource(query)
	if err != nil {
		return 0, err
	}
	doc, err := parser.Parse(parser.ParseParams{
		Source:  normalized,
		Options: parser.ParseOptions{NoLocation: true, NoSource: true},
	})
	if err != nil {
		return 0, err
	}
	c := &docCounter{
		ctx:       ctx,
		frags:     map[string]*ast.FragmentDefinition{},
		memo:      map[string]int{},
		active:    map[string]bool{},
		limit:     limit,
		maxVisits: maxNodes,
	}
	for _, d := range doc.Definitions {
		if f, ok := d.(*ast.FragmentDefinition); ok && f.Name != nil {
			c.frags[f.Name.Value] = f
		}
	}
	most, found := 0, false
	for _, d := range doc.Definitions {
		op, ok := d.(*ast.OperationDefinition)
		if !ok {
			continue
		}
		if operationName != "" && (op.Name == nil || op.Name.Value != operationName) {
			continue
		}
		found = true
		n, err := c.set(op.SelectionSet, 0)
		if err != nil {
			return 0, err
		}
		if n > most {
			most = n
		}
	}
	if !found {
		return 0, errNoOperation
	}
	return most, nil
}

type docCounter struct {
	ctx       context.Context
	frags     map[string]*ast.FragmentDefinition
	memo      map[string]int
	active    map[string]bool
	limit     int
	visits    int
	maxVisits int
}

// set counts the fields a selection set contributes at the root, saturating at
// limit+1.
func (c *docCounter) set(ss *ast.SelectionSet, depth int) (int, error) {
	if ss == nil {
		return 0, nil
	}
	n := 0
	for _, sel := range ss.Selections {
		c.visits++
		if c.visits > c.maxVisits {
			return 0, errTooComplex
		}
		if c.visits&0xff == 0 {
			if err := c.ctx.Err(); err != nil {
				return 0, err
			}
		}
		switch s := sel.(type) {
		case *ast.Field:
			n++
		case *ast.InlineFragment:
			if depth >= maxNesting {
				return 0, errTooComplex
			}
			k, err := c.set(s.SelectionSet, depth+1)
			if err != nil {
				return 0, err
			}
			n += k
		case *ast.FragmentSpread:
			if s.Name == nil {
				return 0, errUnknownFragment
			}
			k, err := c.fragment(s.Name.Value, depth+1)
			if err != nil {
				return 0, err
			}
			n += k
		}
		if n > c.limit {
			return c.limit + 1, nil // already over; nothing more to learn
		}
	}
	return n, nil
}

func (c *docCounter) fragment(name string, depth int) (int, error) {
	if v, ok := c.memo[name]; ok {
		return v, nil
	}
	f, ok := c.frags[name]
	if !ok {
		return 0, errUnknownFragment
	}
	if c.active[name] {
		return 0, errCyclicFragment
	}
	if depth > maxNesting {
		return 0, errTooComplex
	}
	c.active[name] = true
	v, err := c.set(f.SelectionSet, depth)
	delete(c.active, name)
	if err != nil {
		return 0, err
	}
	c.memo[name] = v
	return v, nil
}
