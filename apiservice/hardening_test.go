package apiservice

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/iotexproject/go-pkgs/crypto"
	"github.com/iotexproject/iotex-analyser-api/api"
	"github.com/iotexproject/iotex-analyser-api/auth"
	"github.com/iotexproject/iotex-analyser-api/config"
	"github.com/iotexproject/iotex-analyser-api/db"
	"github.com/iotexproject/iotex-antenna-go/v2/jwt"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	graphqlruntime "github.com/ysugimoto/grpc-graphql-gateway/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// All tests here use an in-memory SQLite database, loopback listeners and
// httptest; nothing leaves the process.

// useSQLite points the db package at a private in-memory database. The missing
// tables make every real handler fail with a genuine driver error, which is
// exactly what must not reach callers.
func useSQLite(t *testing.T) {
	t.Helper()
	saved := config.Default.Database
	config.Default.Database.Driver = "sqlite3"
	config.Default.Database.Name = fmt.Sprintf("file:%s?mode=memory&cache=shared", strings.ReplaceAll(t.Name(), "/", "_"))
	_, err := db.Connect()
	require.NoError(t, err)
	t.Cleanup(func() { config.Default.Database = saved })
}

func setMaxPageSize(t *testing.T, n uint64) {
	t.Helper()
	saved := config.Default.Pagination.MaxPageSize
	config.Default.Pagination.MaxPageSize = n
	t.Cleanup(func() { config.Default.Pagination.MaxPageSize = saved })
}

// leaks are fragments that only a database/driver error would contain.
var leaks = []string{"no such table", "block_action_partition", "SELECT", "sqlite", "SQL", "pq:", "syntax error", "failed to get active accounts"}

func requireNoLeak(t *testing.T, body string) {
	t.Helper()
	for _, l := range leaks {
		require.NotContains(t, body, l)
	}
}

// startGRPC serves the production interceptor chain on a loopback port.
func startGRPC(t *testing.T) *grpc.ClientConn {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpcServerOptions()...)
	api.RegisterAccountServiceServer(srv, &AccountService{})
	api.RegisterStakingServiceServer(srv, &StakingService{})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestSanitizeError(t *testing.T) {
	dbErr := errors.Wrap(errors.New(`pq: relation "block" does not exist; SELECT * FROM block`), "failed to get blocks")

	got := sanitizeError("/api.X/Y", dbErr)
	require.Equal(t, codes.Internal, status.Code(got))
	require.Equal(t, "internal error", status.Convert(got).Message())

	// Deliberate client errors pass through untouched.
	for _, c := range []codes.Code{codes.InvalidArgument, codes.NotFound, codes.PermissionDenied, codes.FailedPrecondition, codes.OutOfRange} {
		in := status.Error(c, "something the caller should see")
		require.Equal(t, in, sanitizeError("/m", in))
	}
	require.NoError(t, sanitizeError("/m", nil))

	// A status that is itself Internal/Unknown may carry formatted internals.
	for _, c := range []codes.Code{codes.Internal, codes.Unknown, codes.DataLoss} {
		out := sanitizeError("/m", status.Error(c, `pq: syntax error at or near "FROM"`))
		require.Equal(t, codes.Internal, status.Code(out))
		require.Equal(t, "internal error", status.Convert(out).Message())
	}
	// Upstream "unavailable" text usually names a host.
	out := sanitizeError("/m", status.Error(codes.Unavailable, "dial tcp 10.1.2.3:443: connect: refused"))
	require.Equal(t, codes.Unavailable, status.Code(out))
	require.NotContains(t, status.Convert(out).Message(), "10.1.2.3")

	// A status buried in a wrapper is not trusted: the wrapper text is unknown.
	wrapped := errors.Wrap(status.Error(codes.InvalidArgument, "bad"), `pq: duplicate key value violates unique constraint "x"`)
	require.Equal(t, codes.Internal, status.Code(sanitizeError("/m", wrapped)))

	require.Equal(t, codes.Canceled, status.Code(sanitizeError("/m", context.Canceled)))
	require.Equal(t, codes.DeadlineExceeded, status.Code(sanitizeError("/m", errors.Wrap(context.DeadlineExceeded, "q"))))
}

func TestHandlerErrorIsRawButTransportsHideIt(t *testing.T) {
	useSQLite(t)
	ctx := context.Background()
	req := &api.ActiveAccountsRequest{Count: 1}

	// Sanity: the handler itself does produce driver/SQL text, so the checks
	// below are meaningful.
	_, rawErr := (&AccountService{}).ActiveAccounts(ctx, req)
	require.Error(t, rawErr)
	require.Contains(t, rawErr.Error(), "no such table")
	require.Contains(t, rawErr.Error(), "block_action_partition")

	conn := startGRPC(t)

	t.Run("gRPC", func(t *testing.T) {
		_, err := api.NewAccountServiceClient(conn).ActiveAccounts(ctx, req)
		require.Equal(t, codes.Internal, status.Code(err))
		require.Equal(t, "internal error", status.Convert(err).Message())
		requireNoLeak(t, err.Error())
	})

	t.Run("HTTP REST", func(t *testing.T) {
		gw := runtime.NewServeMux(runtime.WithErrorHandler(gatewayErrorHandler))
		require.NoError(t, api.RegisterAccountServiceHandlerServer(ctx, gw, &AccountService{}))
		rr := httptest.NewRecorder()
		hr := httptest.NewRequest("POST", "/api.AccountService.ActiveAccounts", strings.NewReader(`{"count":1}`))
		gw.ServeHTTP(rr, hr)
		require.Equal(t, http.StatusInternalServerError, rr.Code)
		require.Contains(t, rr.Body.String(), "internal error")
		requireNoLeak(t, rr.Body.String())
	})

	t.Run("GraphQL", func(t *testing.T) {
		mux := graphqlruntime.NewServeMux()
		require.NoError(t, api.RegisterAccountServiceGraphqlHandler(mux, conn))
		rr := httptest.NewRecorder()
		hr := httptest.NewRequest("POST", "/graphql", strings.NewReader(`{ ActiveAccounts(count: 1) { activeAccounts } }`))
		mux.ServeHTTP(rr, hr)
		require.Contains(t, rr.Body.String(), "internal error")
		requireNoLeak(t, rr.Body.String())
	})
}

func TestGRPCPanicIsInternalAndGeneric(t *testing.T) {
	// db is not connected for this server's handler: StakingService.GetBucketList
	// dereferences a nil *gorm.DB. Reset it by pointing at a closed state is not
	// possible, so use a handler that panics directly.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpcServerOptions()...)
	api.RegisterChainServiceServer(srv, &panicChain{})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	_, err = api.NewChainServiceClient(conn).GetLatestBlockHeight(context.Background(), &api.GetLatestBlockHeightRequest{})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Equal(t, "internal error", status.Convert(err).Message())
}

type panicChain struct {
	api.UnimplementedChainServiceServer
}

func (*panicChain) GetLatestBlockHeight(context.Context, *api.GetLatestBlockHeightRequest) (*api.GetLatestBlockHeightResponse, error) {
	var m map[string]int
	m["x"] = 1 // panics with a Go runtime message
	return nil, nil
}

func TestShortAndEmptyAddressesAreInvalidArgumentNotPanic(t *testing.T) {
	useSQLite(t)
	ctx := context.Background()
	bad := []string{"", "0", "x", "0x", "0X", "0xzz"}
	for _, addr := range bad {
		t.Run(fmt.Sprintf("addr=%q", addr), func(t *testing.T) {
			require.NotPanics(t, func() {
				_, err := (&ActionsService{}).GetEvmTransferDetailListByAddress(ctx, &api.ActionsRequest{Address: addr})
				require.Equal(t, codes.InvalidArgument, status.Code(err), "GetEvmTransferDetailListByAddress")

				_, err = (&ActionsService{}).GetAllActionsByAddress(ctx, &api.ActionsRequest{Address: addr})
				require.Equal(t, codes.InvalidArgument, status.Code(err), "GetAllActionsByAddress")

				_, err = (&StakingService{}).VoteByHeight(ctx, &api.VoteByHeightRequest{Address: []string{addr}})
				require.Equal(t, codes.InvalidArgument, status.Code(err), "VoteByHeight")

				_, err = (&AccountService{}).Erc20TokenBalanceByHeight(ctx, &api.Erc20TokenBalanceByHeightRequest{
					ContractAddress: addr, Address: []string{"io1abc"}})
				require.Equal(t, codes.InvalidArgument, status.Code(err), "Erc20TokenBalanceByHeight contract")

				_, err = (&AccountService{}).Erc20TokenBalanceByHeight(ctx, &api.Erc20TokenBalanceByHeightRequest{
					ContractAddress: "io1abc", Address: []string{addr}})
				require.Equal(t, codes.InvalidArgument, status.Code(err), "Erc20TokenBalanceByHeight address")
			})
		})
	}
}

func TestCandidateVoteByHeightEmptyAddress(t *testing.T) {
	useSQLite(t)
	require.NoError(t, db.DB().AutoMigrate(&db.IndexHeight{}))
	require.NotPanics(t, func() {
		_, err := (&StakingService{}).CandidateVoteByHeight(context.Background(), &api.CandidateVoteByHeightRequest{Address: []string{""}})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})
}

func TestOversizedLimitIsClampedToConfiguredMax(t *testing.T) {
	useSQLite(t)
	setMaxPageSize(t, 5)
	gdb := db.DB()
	ctx := context.Background()
	const owner = "io1owner"

	require.NoError(t, gdb.Exec(`CREATE TABLE block_receipt_transaction (id INTEGER PRIMARY KEY, action_hash TEXT, block_height INTEGER, sender TEXT, recipient TEXT, amount TEXT)`).Error)
	require.NoError(t, gdb.Exec(`CREATE TABLE block (block_height INTEGER, block_hash TEXT, timestamp INTEGER)`).Error)
	require.NoError(t, gdb.Exec(`CREATE TABLE staking_buckets (id INTEGER PRIMARY KEY, bucket_id INTEGER, candidate TEXT, create_time TEXT, unstake_start_time TEXT, staked_amount TEXT, owner_address TEXT)`).Error)
	for i := 1; i <= 20; i++ {
		require.NoError(t, gdb.Exec(`INSERT INTO block_receipt_transaction (action_hash, block_height, sender, recipient, amount) VALUES (?,?,?,?,?)`, fmt.Sprintf("h%d", i), i, owner, "io1x", "1").Error)
		require.NoError(t, gdb.Exec(`INSERT INTO block VALUES (?,?,?)`, i, fmt.Sprintf("b%d", i), 1000+i).Error)
		require.NoError(t, gdb.Exec(`INSERT INTO staking_buckets (bucket_id, candidate, owner_address) VALUES (?,?,?)`, i, "c", owner).Error)
	}

	t.Run("ActionsService size", func(t *testing.T) {
		resp, err := (&ActionsService{}).GetEvmTransferDetailListByAddress(ctx, &api.ActionsRequest{Address: owner, Size: 1 << 40})
		require.NoError(t, err)
		require.Equal(t, uint64(20), resp.Count, "the count is not paged")
		require.Len(t, resp.Results, 5)

		resp, err = (&ActionsService{}).GetEvmTransferDetailListByAddress(ctx, &api.ActionsRequest{Address: owner})
		require.NoError(t, err)
		require.Len(t, resp.Results, 5, "the default page (25) is bounded too")
	})
	t.Run("StakingService GetStakingHistory limit", func(t *testing.T) {
		resp, err := (&StakingService{}).GetStakingHistory(ctx, &api.GetStakingHistoryRequest{OwnerAddress: owner, Limit: 1 << 40})
		require.NoError(t, err)
		require.Equal(t, uint64(20), resp.Total)
		require.Len(t, resp.Data, 5)
	})
	t.Run("limit below the cap is honoured", func(t *testing.T) {
		resp, err := (&ActionsService{}).GetEvmTransferDetailListByAddress(ctx, &api.ActionsRequest{Address: owner, Size: 3})
		require.NoError(t, err)
		require.Len(t, resp.Results, 3)
	})
}

func TestNFTTransferCountIsBounded(t *testing.T) {
	f, err := newNFTTransferFilter("", "")
	require.NoError(t, err)
	q, _ := f.union(maxNFTTransferCount)
	require.Equal(t, 3, strings.Count(q, "LIMIT 10000"), "each table is scanned at most 10000 rows")
	require.NotContains(t, q, "1000000")
	require.Equal(t, 10000, maxNFTTransferCount)
}

// ---- the assembled HTTP surface: auth + limits + error hiding -------------

type httpFixture struct {
	h       http.Handler
	token   func() string
	limiter *auth.Limiter
}

func newFixture(t *testing.T, limits auth.Limits) *httpFixture {
	t.Helper()
	useSQLite(t)
	ctx := context.Background()
	gw := runtime.NewServeMux(runtime.WithErrorHandler(gatewayErrorHandler))
	require.NoError(t, api.RegisterAccountServiceHandlerServer(ctx, gw, &AccountService{}))
	require.NoError(t, api.RegisterStakingServiceHandlerServer(ctx, gw, &StakingService{}))
	gqlMux := graphqlruntime.NewServeMux()
	require.NoError(t, api.RegisterAccountServiceGraphqlHandler(gqlMux, startGRPC(t)))
	playground := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("PLAYGROUND")) })

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	n := int64(0)
	limiter := auth.NewLimiter(limits)
	return &httpFixture{
		h:       newHTTPMux(gw, gqlMux, playground, http.NotFoundHandler(), limiter),
		limiter: limiter,
		token: func() string {
			n++
			tok, err := jwt.SignJWT(time.Now().Unix()-1000+n, time.Now().Add(time.Hour).Unix(), auth.AnalyserAPI, jwt.READ, key)
			require.NoError(t, err)
			return tok
		},
	}
}

func (f *httpFixture) do(method, path, body, authz string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.RemoteAddr = "192.0.2.9:5555"
	if authz != "" {
		r.Header.Set("Authorization", "Bearer "+authz)
	}
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, r)
	return rr
}

const topAccountsPath = "/api.AccountService.ActiveAccounts"

func TestHTTPSurface_DatabaseErrorsAreGeneric(t *testing.T) {
	f := newFixture(t, auth.Limits{IssuerPerMinute: 100})
	rr := f.do("POST", topAccountsPath, `{"count":1}`, f.token())
	require.Equal(t, http.StatusInternalServerError, rr.Code)
	require.Contains(t, rr.Body.String(), "internal error")
	requireNoLeak(t, rr.Body.String())

	rr = f.do("POST", "/graphql", `{ ActiveAccounts(count: 1) { activeAccounts } }`, f.token())
	require.Contains(t, rr.Body.String(), "internal error")
	requireNoLeak(t, rr.Body.String())
}

func TestHTTPSurface_GraphQLGetNeedsToken(t *testing.T) {
	f := newFixture(t, auth.Limits{IssuerPerMinute: 100})
	q := "/graphql?query=%7B+ActiveAccounts%28count%3A1%29+%7B+activeAccounts+%7D+%7D"

	rr := f.do("GET", q, "", "")
	require.Contains(t, rr.Body.String(), `"unauthorized"`)
	require.NotContains(t, rr.Body.String(), "PLAYGROUND")
	require.NotContains(t, rr.Body.String(), "internal error", "the query must not even run")

	rr = f.do("GET", "/graphql", "", "")
	require.Equal(t, 200, rr.Code)
	require.Equal(t, "PLAYGROUND", rr.Body.String())

	rr = f.do("POST", "/graphql", `{ ActiveAccounts(count: 1) { activeAccounts } }`, "")
	require.Contains(t, rr.Body.String(), `"unauthorized"`)

	// With a token the query executes (and then hits the empty database).
	rr = f.do("GET", q, "", f.token())
	require.Contains(t, rr.Body.String(), "internal error")
}

func TestHTTPSurface_UnauthenticatedEndpointAndIPQuota(t *testing.T) {
	body := `{"address":[""],"height":1}`
	path := "/api.StakingService.VoteByHeight"

	t.Run("IP quota off: unchanged", func(t *testing.T) {
		f := newFixture(t, auth.Limits{IPEnabled: false, IPPerMinute: 2})
		for i := 0; i < 10; i++ {
			rr := f.do("POST", path, body, "")
			require.Equal(t, http.StatusBadRequest, rr.Code, "empty address is InvalidArgument, not a panic or 500: %s", rr.Body)
		}
	})
	t.Run("IP quota on: limited", func(t *testing.T) {
		f := newFixture(t, auth.Limits{IPEnabled: true, IPPerMinute: 2})
		require.Equal(t, http.StatusBadRequest, f.do("POST", path, body, "").Code)
		require.Equal(t, http.StatusBadRequest, f.do("POST", path, body, "").Code)
		require.Equal(t, http.StatusTooManyRequests, f.do("POST", path, body, "").Code)
	})
}

func TestHTTPSurface_IssuerQuotaWithFreshTokens(t *testing.T) {
	f := newFixture(t, auth.Limits{IssuerPerMinute: 5})
	for i := 0; i < 5; i++ {
		require.NotEqual(t, http.StatusTooManyRequests, f.do("POST", topAccountsPath, `{"count":1}`, f.token()).Code)
	}
	require.Equal(t, http.StatusTooManyRequests, f.do("POST", topAccountsPath, `{"count":1}`, f.token()).Code)
	// The same allowance covers GraphQL.
	rr := f.do("POST", "/graphql", `{ ActiveAccounts(count: 1) { activeAccounts } }`, f.token())
	require.Equal(t, http.StatusTooManyRequests, rr.Code)
}

func TestHTTPSurface_MalformedJWTIsUnauthorized(t *testing.T) {
	f := newFixture(t, auth.Limits{})
	for _, tok := range []string{
		"eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiIifQ.c2ln",   // empty issuer
		"eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiIwIn0.c2ln",  // one-character issuer
		"eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiJ6eiJ9.c2ln", // non-hex issuer
		"x", "a.b", "...",
	} {
		require.NotPanics(t, func() {
			require.Equal(t, http.StatusUnauthorized, f.do("POST", topAccountsPath, `{}`, tok).Code, tok)
			var out map[string]interface{}
			rr := f.do("POST", "/graphql", `{ ActiveAccounts(count: 1) { activeAccounts } }`, tok)
			require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &out))
			require.Contains(t, rr.Body.String(), "unauthorized")
		}, tok)
	}
}
