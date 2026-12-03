package auth

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
)

// checkGraphQLSize rejects a request whose body (POST and any other method with
// a body) or query string (GET) exceeds graphql.maxBodyBytes. It looks only at
// the number of bytes; the query is not parsed. It reports whether the request
// may proceed; otherwise a 400 has already been written. The request body is
// restored for the executor.
func (l *Limiter) checkGraphQLSize(w http.ResponseWriter, r *http.Request) bool {
	maxBytes := l.limits.GraphQLMaxBodyBytes
	if r.Method == http.MethodGet {
		if int64(len(r.URL.RawQuery)) > maxBytes {
			badGraphQLRequest(w, "request too large")
			return false
		}
		return true
	}
	if r.ContentLength > maxBytes {
		badGraphQLRequest(w, "request too large")
		return false
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		badGraphQLRequest(w, "malformed request body")
		return false
	}
	if int64(len(raw)) > maxBytes {
		badGraphQLRequest(w, "request too large")
		return false
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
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
