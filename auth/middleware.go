package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/iotexproject/go-pkgs/crypto"
	"github.com/iotexproject/iotex-antenna-go/v2/jwt"
)

// unauthenticatedAPI lists the endpoints that are served without a JWT. They
// still go through the per-IP rate limit when it is enabled.
var unauthenticatedAPI = []string{
	"api.StakingService.VoteByHeight",
	"api.StakingService.BucketByID",
	"api.AccountService.Erc20TokenBalanceByHeight",
}

func isUnauthenticatedAPI(path string) bool {
	api := path[strings.LastIndex(path, "/")+1:]
	for _, a := range unauthenticatedAPI {
		if strings.EqualFold(a, api) {
			return true
		}
	}
	return false
}

// ErrInvalidToken is returned for any token that is missing, malformed or
// fails verification.
var ErrInvalidToken = errors.New("invalid token")

// bearerToken extracts the token from an "Authorization: Bearer <token>" value.
func bearerToken(authorization string) string {
	if len(authorization) > 7 && strings.ToUpper(authorization[0:6]) == "BEARER" {
		return authorization[7:]
	}
	return ""
}

// wellFormed cheaply rejects strings that cannot be a compact JWT before they
// reach the signature library.
func wellFormed(token string) bool {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return false
	}
	for _, p := range parts {
		if p == "" {
			return false
		}
	}
	return true
}

// Authenticate validates the Authorization header value and returns the
// verified claims, with Claims.Address set to the issuer's IoTeX address.
//
// It never panics: the JWT library indexes into the (caller-supplied)
// issuer claim while resolving the verification key, so a recover guards
// against malformed tokens that slip past the format check.
func Authenticate(authorization string) (claims *Claims, err error) {
	defer func() {
		if r := recover(); r != nil {
			claims, err = nil, ErrInvalidToken
		}
	}()
	token := bearerToken(authorization)
	if token == "" {
		return nil, ErrInvalidToken
	}
	if !wellFormed(token) {
		return nil, ErrInvalidToken
	}
	jwtoken, verr := jwt.VerifyJWT(token)
	if verr != nil {
		return nil, ErrInvalidToken
	}
	c := &Claims{JWT: jwtoken}
	if perr := c.CheckPermisson(); perr != nil {
		return nil, perr
	}
	pub, kerr := crypto.HexStringToPublicKey(c.Issuer)
	if kerr != nil {
		return nil, ErrInvalidToken
	}
	c.Address = pub.Address().String()
	return c, nil
}

// NewRESTMiddleware authenticates REST requests and enforces the rate limits:
//
//   - the unauthenticated endpoints skip the JWT check but are counted per
//     client IP (when the IP quota is enabled) and by the concurrency cap,
//     unless the request carries a valid token from a whitelisted issuer;
//   - whitelisted issuers are never limited;
//   - every other issuer is counted per issuer address, and per client IP when
//     the IP quota is enabled.
//
// Requests that fail authentication are also counted per client IP, so
// repeated invalid tokens are throttled as well.
func NewRESTMiddleware(l *Limiter) func(http.Handler) http.Handler {
	return func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isUnauthenticatedAPI(r.URL.Path) {
				ctx := context.WithValue(r.Context(), WhitelistCtxKey, true)
				// A caller that presents a valid token from a whitelisted issuer
				// is exempt from every limit here as everywhere else. Anything
				// else -- no token, an invalid one, another issuer -- is treated
				// as anonymous: these endpoints need no token, so a bad one is
				// not an error.
				if authz := r.Header.Get("Authorization"); authz != "" {
					if claims, err := Authenticate(authz); err == nil && IsWhitelistedIssuer(claims.Address) {
						ctx = context.WithValue(ctx, TokenCtxKey, claims)
						h.ServeHTTP(w, r.WithContext(ctx))
						return
					}
				}
				l.anonymous(h).ServeHTTP(w, r.WithContext(ctx))
				return
			}
			claims, err := Authenticate(r.Header.Get("Authorization"))
			if err != nil {
				msg := http.StatusText(http.StatusUnauthorized)
				if err != ErrInvalidToken {
					msg = err.Error() // "token expired" / "token not allowed"
				}
				l.byIP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					http.Error(w, msg, http.StatusUnauthorized)
				})).ServeHTTP(w, r)
				return
			}
			r = r.WithContext(context.WithValue(r.Context(), TokenCtxKey, claims))
			if IsWhitelistedIssuer(claims.Address) {
				h.ServeHTTP(w, r)
				return
			}
			l.byIssuerAndIP(h).ServeHTTP(w, r)
		})
	}
}

// NewGraphQLMiddleware guards /graphql.
//
//   - OPTIONS is answered directly with a cheap 204 and never reaches the
//     GraphQL runtime; it still counts toward the IP quota and the
//     concurrency cap.
//   - A GET without a `query` parameter shows the playground page and needs no
//     token; the page executes nothing.
//   - Everything else, including GET with a `query` (the gateway runs it) and
//     every POST, requires a valid JWT and is rate limited like the REST API.
//     A request whose body or query string exceeds the configured size gets a
//     400 before execution; the query itself is not parsed here.
//
// Authentication failures keep the GraphQL error envelope and HTTP 200 that
// the endpoint has always used.
func NewGraphQLMiddleware(l *Limiter, playground http.Handler) func(http.Handler) http.Handler {
	options := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Allow", "GET, POST, OPTIONS")
		w.WriteHeader(http.StatusNoContent)
	})
	return func(h http.Handler) http.Handler {
		// Reached only after authentication and quotas have passed.
		bounded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if l.checkGraphQLSize(w, r) {
				h.ServeHTTP(w, r)
			}
		})
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodOptions {
				l.anonymous(options).ServeHTTP(w, r)
				return
			}
			if r.Method == http.MethodGet && !r.URL.Query().Has("query") {
				l.byIP(playground).ServeHTTP(w, r)
				return
			}
			claims, err := Authenticate(r.Header.Get("Authorization"))
			if err != nil {
				msg := "Invalid token"
				if err != ErrInvalidToken {
					msg = err.Error()
				} else if bearerToken(r.Header.Get("Authorization")) == "" {
					msg = "authorization header is required"
				}
				l.byIP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					writeGraphQLError(w, "unauthorized", msg)
				})).ServeHTTP(w, r)
				return
			}
			r = r.WithContext(context.WithValue(r.Context(), TokenCtxKey, claims))
			if IsWhitelistedIssuer(claims.Address) {
				bounded.ServeHTTP(w, r)
				return
			}
			l.byIssuerAndIP(bounded).ServeHTTP(w, r)
		})
	}
}

func writeGraphQLError(w http.ResponseWriter, code, message string) {
	body, _ := json.Marshal(map[string]interface{}{
		"errors": []map[string]interface{}{{
			"message":    message,
			"extensions": map[string]string{"code": code},
		}},
	})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(body) // nolint: errcheck
}
