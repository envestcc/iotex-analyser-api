package auth

import (
	"bytes"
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

	n, err := countRootFields(req.Query, req.OperationName, l.limits.GraphQLMaxRootFields)
	if err != nil {
		badGraphQLRequest(w, "invalid query")
		return false
	}
	if n > l.limits.GraphQLMaxRootFields {
		badGraphQLRequest(w, "query selects too many fields")
		return false
	}
	return true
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

// countRootFields returns how many root fields the operation selects, with
// fragments expanded. Counting stops as soon as the total passes limit, so a
// fragment that fans out cannot make the count itself expensive; the returned
// value is then some number above limit rather than the exact total. When
// operationName is empty every operation in the document is considered and the
// largest count wins.
func countRootFields(query, operationName string, limit int) (int, error) {
	doc, err := parser.Parse(parser.ParseParams{
		Source:  query,
		Options: parser.ParseOptions{NoLocation: true, NoSource: true},
	})
	if err != nil {
		return 0, err
	}
	fragments := map[string]*ast.FragmentDefinition{}
	for _, d := range doc.Definitions {
		if f, ok := d.(*ast.FragmentDefinition); ok && f.Name != nil {
			fragments[f.Name.Value] = f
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
		budget := limit + 1
		count(op.SelectionSet, fragments, &budget, 0)
		if used := limit + 1 - budget; used > most {
			most = used
		}
	}
	if !found {
		return 0, errNoOperation
	}
	return most, nil
}

var errNoOperation = errors.New("no operation to execute")

// count walks a selection set, consuming budget for each field. It returns
// early once the budget is exhausted.
func count(set *ast.SelectionSet, fragments map[string]*ast.FragmentDefinition, budget *int, depth int) {
	if set == nil {
		return
	}
	for _, sel := range set.Selections {
		if *budget <= 0 {
			return
		}
		switch s := sel.(type) {
		case *ast.Field:
			*budget--
		case *ast.InlineFragment:
			count(s.SelectionSet, fragments, budget, depth+1)
		case *ast.FragmentSpread:
			if depth >= maxFragmentDepth {
				*budget = 0 // cyclic or absurdly nested: treat as over the limit
				return
			}
			if s.Name != nil {
				if f, ok := fragments[s.Name.Value]; ok {
					count(f.SelectionSet, fragments, budget, depth+1)
				}
			}
		}
	}
}
