package apiservice

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/iotexproject/go-pkgs/crypto"
	"github.com/iotexproject/iotex-analyser-api/api"
	"github.com/iotexproject/iotex-analyser-api/api/pagination"
	"github.com/iotexproject/iotex-analyser-api/auth"
	"github.com/iotexproject/iotex-analyser-api/common"
	"github.com/iotexproject/iotex-analyser-api/config"
	"github.com/iotexproject/iotex-analyser-api/db"
	"github.com/iotexproject/iotex-analyser-api/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"gorm.io/gorm/logger"
)

// ---- stream panics ------------------------------------------------------------

type panicStream struct {
	api.UnimplementedStreamServiceServer
}

func (*panicStream) Supply(*api.SupplyRequest, api.StreamService_SupplyServer) error {
	panic("synthetic stream panic")
}

func TestStreamPanicGoesThroughRealChainAndIsInternal(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := newGRPCServer(context.Background(), func(_ context.Context, s *grpc.Server) {
		api.RegisterStreamServiceServer(s, &panicStream{})
	})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := api.NewStreamServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for i := 0; i < 2; i++ { // the process survives and keeps serving
		stream, err := client.Supply(ctx, &api.SupplyRequest{})
		require.NoError(t, err)
		_, err = stream.Recv()
		require.Equal(t, codes.Internal, status.Code(err))
		require.Equal(t, "internal error", status.Convert(err).Message())
		require.NotContains(t, err.Error(), "synthetic")
	}

}

func TestStreamDatabaseErrorIsGeneric(t *testing.T) {
	useSQLite(t) // no tables: the real handler fails with a driver error
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := newGRPCServer(context.Background(), func(_ context.Context, s *grpc.Server) {
		api.RegisterStreamServiceServer(s, &StreamService{})
	})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := api.NewStreamServiceClient(conn).Supply(ctx, &api.SupplyRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Equal(t, codes.Internal, status.Code(err))
	require.Equal(t, "internal error", status.Convert(err).Message())
	require.NotContains(t, err.Error(), "account_income")
	requireNoLeak(t, err.Error())
}

// ---- native gRPC defaults -------------------------------------------------------

func hasReflection(srv *grpc.Server) bool {
	for name := range srv.GetServiceInfo() {
		if strings.Contains(name, "ServerReflection") {
			return true
		}
	}
	return false
}

func TestNativeGRPCDefaultsAreLoopbackWithoutReflection(t *testing.T) {
	saved := config.Default.Server
	defer func() { config.Default.Server = saved }()
	// The built-in defaults (nothing in this package calls config.New).
	require.Equal(t, "127.0.0.1:8888", config.Default.Server.GrpcListenAddr())
	require.False(t, config.Default.Server.GrpcReflectionEnabled())
	srv := newGRPCServer(context.Background(), func(context.Context, *grpc.Server) {})
	require.False(t, hasReflection(srv), "reflection is not registered by default")

	config.Default.Server.GrpcDisableReflection = false
	srv = newGRPCServer(context.Background(), func(context.Context, *grpc.Server) {})
	require.True(t, hasReflection(srv), "explicit opt-in registers reflection")
}

// ---- pagination: the remaining handlers --------------------------------------------

func TestBookKeepingPaginationIsBounded(t *testing.T) {
	useSQLite(t)
	setMaxPageSize(t, 2)
	for _, q := range []string{
		`CREATE TABLE hermes_account_rewards (epoch_number INTEGER, candidate_name TEXT, epoch_reward TEXT, block_reward TEXT, foundation_bonus TEXT)`,
		`CREATE TABLE hermes_voting_results (epoch_number INTEGER, delegate_name TEXT, total_weighted_votes TEXT)`,
		`CREATE TABLE hermes_aggregate_votings (epoch_number INTEGER, candidate_name TEXT, voter_address TEXT, aggregate_votes TEXT)`,
		`INSERT INTO hermes_account_rewards VALUES (1,'c','100','0','0')`,
		`INSERT INTO hermes_voting_results VALUES (1,'c','3')`,
	} {
		require.NoError(t, db.DB().Exec(q).Error)
	}
	for i := 0; i < 5; i++ {
		k, err := crypto.GenerateKey()
		require.NoError(t, err)
		require.NoError(t, db.DB().Exec(`INSERT INTO hermes_aggregate_votings VALUES (1,'c',?,'1')`, k.PublicKey().Address().String()).Error)
	}
	call := func(p *pagination.Pagination) (*api.BookKeepingResponse, error) {
		return (&DelegateService{}).BookKeeping(context.Background(), &api.BookKeepingRequest{
			StartEpoch: 1, EpochCount: 1, DelegateName: "c", EpochRewardPerc: 100, Pagination: p})
	}
	for name, p := range map[string]*pagination.Pagination{
		"nil pagination": nil, "empty pagination": {}, "first=MaxUint64": {First: ^uint64(0)}, "first=1000": {First: 1000},
	} {
		r, err := call(p)
		require.NoError(t, err, name)
		require.Equal(t, uint64(5), r.Count, name)
		require.Len(t, r.RewardDistribution, 2, name+": capped at the configured maximum")
	}
	r, err := call(&pagination.Pagination{First: 1})
	require.NoError(t, err)
	require.Len(t, r.RewardDistribution, 1)
	r, err = call(&pagination.Pagination{Skip: 4, First: 10})
	require.NoError(t, err)
	require.Len(t, r.RewardDistribution, 1, "the last row")
	_, err = call(&pagination.Pagination{Skip: 5})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestPageBounds(t *testing.T) {
	setMaxPageSize(t, 3)
	for _, c := range []struct {
		total, lo, hi uint64
		p             *pagination.Pagination
	}{
		{10, 0, 3, nil},
		{10, 0, 3, &pagination.Pagination{}},
		{10, 0, 3, &pagination.Pagination{First: ^uint64(0)}},
		{10, 2, 4, &pagination.Pagination{Skip: 2, First: 2}},
		{10, 8, 10, &pagination.Pagination{Skip: 8, First: 3}},
		{10, 10, 10, &pagination.Pagination{Skip: 10}},
		{10, 10, 10, &pagination.Pagination{Skip: 1 << 40}},
		{0, 0, 0, nil},
	} {
		lo, hi := common.PageBounds(c.total, c.p)
		require.Equal(t, c.lo, lo)
		require.Equal(t, c.hi, hi)
	}
}

func TestExitQueueAndFixedCapsRespectGlobalMax(t *testing.T) {
	setupExitQueueDB(t)
	rows := make([]model.CandidateExitQueue, 0, 150)
	for i := 0; i < 150; i++ {
		rows = append(rows, model.CandidateExitQueue{CandidateIdentity: fmt.Sprintf("io1c%d", i), Status: "requested"})
	}
	seedExitQueue(t, rows)
	svc := &ExitQueueService{}

	setMaxPageSize(t, 5000)
	resp, err := svc.GetExitQueue(context.Background(), &api.GetExitQueueRequest{First: 1 << 40})
	require.NoError(t, err)
	require.Len(t, resp.Exits, 100, "the endpoint's own ceiling still applies")

	setMaxPageSize(t, 7)
	resp, err = svc.GetExitQueue(context.Background(), &api.GetExitQueueRequest{First: 1 << 40})
	require.NoError(t, err)
	require.Len(t, resp.Exits, 7, "a lower global maximum wins")
	resp, err = svc.GetExitQueue(context.Background(), &api.GetExitQueueRequest{First: -5, Skip: -3})
	require.NoError(t, err)
	require.Len(t, resp.Exits, 7, "negative values fall back to the default, bounded by the maximum")
}

// ---- NFT transfer count keeps its original contract ---------------------------------

type sqlCapture struct {
	logger.Interface
	sql []string
}

func (c *sqlCapture) Trace(_ context.Context, _ time.Time, fc func() (string, int64), _ error) {
	q, _ := fc()
	c.sql = append(c.sql, q)
}

func TestNFTTransferCountIsNotCapped(t *testing.T) {
	useSQLite(t)
	cap := &sqlCapture{Interface: logger.Discard}
	db.DB().Config.Logger = cap
	// The Postgres-only SQL fails on SQLite; the statement is still logged.
	_, _ = (&XRC721Service{}).GetNFTTransferList(context.Background(), &api.GetNFTTransferListRequest{})
	var countQ string
	for _, q := range cap.sql {
		if strings.Contains(q, "SELECT COUNT(*) FROM") {
			countQ = q
		}
	}
	require.NotEmpty(t, countQ, "the count statement ran: %v", cap.sql)
	require.Equal(t, 3, strings.Count(countQ, "LIMIT 1000000"), "each source is counted up to 1,000,000 rows")
	require.NotContains(t, countQ, "LIMIT 10000)")
}

// ---- the assembled HTTP surface: new limits end to end ---------------------------------

func TestHTTPSurface_GraphQLRequestSizeLimit(t *testing.T) {
	saved := config.Default.GraphQL.MaxBodyBytes
	defer func() { config.Default.GraphQL.MaxBodyBytes = saved }()
	f := newFixture(t, auth.Limits{IssuerPerMinute: 100, GraphQLMaxBodyBytes: 256})
	require.NoError(t, db.DB().Exec(`CREATE TABLE block_action_partition (sender TEXT, block_height INTEGER)`).Error)
	require.NoError(t, db.DB().Exec(`INSERT INTO block_action_partition VALUES ('io1owner',1)`).Error)

	small := `{ ActiveAccounts(count:1) { activeAccounts } }`
	big := `{ ActiveAccounts(count:1) { activeAccounts } }` + strings.Repeat(" ", 1000)

	rr := f.do("POST", "/graphql", small, f.token())
	require.Equal(t, http.StatusOK, rr.Code)
	require.Contains(t, rr.Body.String(), `"activeAccounts"`, "a request within the limit still executes")

	rr = f.do("POST", "/graphql", big, f.token())
	require.Equal(t, http.StatusBadRequest, rr.Code)
	require.NotContains(t, rr.Body.String(), `"activeAccounts"`, "nothing was executed")

	rr = f.do("GET", "/graphql?query="+strings.ReplaceAll(big, " ", "+"), "", f.token())
	require.Equal(t, http.StatusBadRequest, rr.Code)
}

func TestHTTPSurface_OptionsIsCheapAndCounted(t *testing.T) {
	f := newFixture(t, auth.Limits{IPEnabled: true, IPPerMinute: 2})
	for i := 0; i < 2; i++ {
		rr := f.do("OPTIONS", "/graphql?query={a}", "", "")
		require.Equal(t, http.StatusNoContent, rr.Code)
		require.Empty(t, rr.Body.String(), "no GraphQL runtime output")
	}
	require.Equal(t, http.StatusTooManyRequests, f.do("OPTIONS", "/graphql", "", "").Code)
}

func TestHTTPSurface_ConcurrencyCapAppliesToFreshIdentities(t *testing.T) {
	f := newFixture(t, auth.Limits{IssuerPerMinute: 1000, MaxConcurrent: 1})
	// Park one request inside the executor's slot, then see a different
	// identity from a different address get refused.
	gate := make(chan struct{})
	started := make(chan struct{})
	slow := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-gate
	})
	h := auth.NewRESTMiddleware(f.limiter)(slow)
	done := make(chan struct{})
	go func() {
		defer close(done)
		rr := httptestDo(h, "POST", topAccountsPath, f.token(), "198.51.100.1")
		require.Equal(t, http.StatusOK, rr)
	}()
	<-started
	require.Equal(t, http.StatusServiceUnavailable, httptestDo(h, "POST", topAccountsPath, f.token(), "198.51.100.2"))
	close(gate)
	<-done
}

func httptestDo(h http.Handler, method, path, token, ip string) int {
	r, _ := http.NewRequest(method, path, strings.NewReader(`{}`))
	r.RemoteAddr = ip + ":1"
	r.Header.Set("Authorization", "Bearer "+token)
	rec := &codeRecorder{header: http.Header{}}
	h.ServeHTTP(rec, r)
	if rec.code == 0 {
		return http.StatusOK
	}
	return rec.code
}

type codeRecorder struct {
	header http.Header
	code   int
}

func (c *codeRecorder) Header() http.Header         { return c.header }
func (c *codeRecorder) Write(b []byte) (int, error) { return len(b), nil }
func (c *codeRecorder) WriteHeader(code int)        { c.code = code }
