package apiservice

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"runtime/debug"
	"text/template"
	"time"

	grpc_middleware "github.com/grpc-ecosystem/go-grpc-middleware"
	grpc_recovery "github.com/grpc-ecosystem/go-grpc-middleware/recovery"
	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-prometheus"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/iotexproject/iotex-analyser-api/api"
	"github.com/iotexproject/iotex-analyser-api/auth"
	"github.com/iotexproject/iotex-analyser-api/config"
	"github.com/iotexproject/iotex-analyser-api/db"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	graphqlruntime "github.com/ysugimoto/grpc-graphql-gateway/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
)

// DocsHTML embed the docs HTML
var DocsHTML embed.FS
var (
	customFunc grpc_recovery.RecoveryHandlerFunc
)

const (
	// MaxRecvMsgSize is the max recv size
	MaxRecvMsgSize = 1024 * 1024 * 40 // 40 MB
	// MaxSendMsgSize is the max send size
	MaxSendMsgSize = 1024 * 1024 * 40 // 40 MB
)

func registerAPIService(ctx context.Context, grpcServer *grpc.Server) {
	api.RegisterAccountServiceServer(grpcServer, &AccountService{})
	api.RegisterStakingServiceServer(grpcServer, &StakingService{})
	api.RegisterActionsServiceServer(grpcServer, &ActionsService{})
	api.RegisterDelegateServiceServer(grpcServer, &DelegateService{})
	api.RegisterChainServiceServer(grpcServer, &ChainService{})
	api.RegisterActionServiceServer(grpcServer, &ActionService{})
	api.RegisterVotingServiceServer(grpcServer, &VotingService{})
	api.RegisterXRC20ServiceServer(grpcServer, &XRC20Service{})
	api.RegisterXRC721ServiceServer(grpcServer, &XRC721Service{})
	api.RegisterHermesServiceServer(grpcServer, &HermesService{})
	api.RegisterStreamServiceServer(grpcServer, &StreamService{})
	api.RegisterApprovalServiceServer(grpcServer, &ApprovalService{})
	api.RegisterExitQueueServiceServer(grpcServer, &ExitQueueService{})
	api.RegisterIotexscanServiceServer(grpcServer, &IotexscanService{})
	api.RegisterVoterRewardServiceServer(grpcServer, &VoterRewardService{})
}

func registerProxyAPIService(ctx context.Context, mux *runtime.ServeMux) error {
	if err := api.RegisterAccountServiceHandlerServer(ctx, mux, &AccountService{}); err != nil {
		return err
	}
	if err := api.RegisterStakingServiceHandlerServer(ctx, mux, &StakingService{}); err != nil {
		return err
	}
	if err := api.RegisterActionsServiceHandlerServer(ctx, mux, &ActionsService{}); err != nil {
		return err
	}
	if err := api.RegisterDelegateServiceHandlerServer(ctx, mux, &DelegateService{}); err != nil {
		return err
	}
	if err := api.RegisterChainServiceHandlerServer(ctx, mux, &ChainService{}); err != nil {
		return err
	}
	if err := api.RegisterActionServiceHandlerServer(ctx, mux, &ActionService{}); err != nil {
		return err
	}
	if err := api.RegisterVotingServiceHandlerServer(ctx, mux, &VotingService{}); err != nil {
		return err
	}
	if err := api.RegisterXRC20ServiceHandlerServer(ctx, mux, &XRC20Service{}); err != nil {
		return err
	}
	if err := api.RegisterXRC721ServiceHandlerServer(ctx, mux, &XRC721Service{}); err != nil {
		return err
	}
	if err := api.RegisterHermesServiceHandlerServer(ctx, mux, &HermesService{}); err != nil {
		return err
	}
	if err := api.RegisterApprovalServiceHandlerServer(ctx, mux, &ApprovalService{}); err != nil {
		return err
	}
	if err := api.RegisterExitQueueServiceHandlerServer(ctx, mux, &ExitQueueService{}); err != nil {
		return err
	}
	if err := api.RegisterVoterRewardServiceHandlerServer(ctx, mux, &VoterRewardService{}); err != nil {
		return err
	}
	if err := api.RegisterIotexscanServiceHandlerServer(ctx, mux, &IotexscanService{}); err != nil {
		return err
	}
	return nil
}

func registerGraphQLAPIService(ctx context.Context, mux *graphqlruntime.ServeMux) error {
	addr := config.Default.Server.GrpcDialAddr()
	conn, err := grpc.DialContext(ctx, addr, grpc.WithInsecure(), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxRecvMsgSize)))
	if err != nil {
		return err
	}
	if err := api.RegisterActionsServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterStakingServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterAccountServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterDelegateServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterChainServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterActionServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterVotingServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterXRC20ServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterXRC721ServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterHermesServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterApprovalServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	if err := api.RegisterExitQueueServiceGraphqlHandler(mux, conn); err != nil {
		return err
	}
	return nil
}

// grpcServerOptions returns the gRPC server options. The error sanitizer sits
// inside the Prometheus interceptor (so metrics see the final code) and outside
// the recovery interceptor (so a recovered panic is sanitized like any other
// error).
func grpcServerOptions() []grpc.ServerOption {
	customFunc = func(p interface{}) (err error) {
		log.Println("panic :", p, string(debug.Stack()))
		return status.Error(codes.Internal, internalErrorMessage)
	}
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxRecvMsgSize),
		grpc.MaxSendMsgSize(MaxSendMsgSize),
		grpc.StreamInterceptor(grpc_middleware.ChainStreamServer(
			grpc_prometheus.StreamServerInterceptor,
			errorSanitizingStreamInterceptor,
			grpc_recovery.StreamServerInterceptor(grpc_recovery.WithRecoveryHandler(customFunc)),
		)),
		grpc.UnaryInterceptor(grpc_middleware.ChainUnaryServer(
			grpc_prometheus.UnaryServerInterceptor,
			errorSanitizingUnaryInterceptor,
			grpc_recovery.UnaryServerInterceptor(grpc_recovery.WithRecoveryHandler(customFunc)),
		)),
	}
}

// StartGRPCService starts the GRPC service
func StartGRPCService(ctx context.Context) error {
	addr := config.Default.Server.GrpcListenAddr()
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	log.Printf("gRPC listening on %s (reflection=%v)", lis.Addr(), config.Default.Server.GrpcReflectionEnabled())
	if tcp, ok := lis.Addr().(*net.TCPAddr); ok && !tcp.IP.IsLoopback() {
		log.Printf("WARNING: native gRPC is reachable beyond loopback and has no authentication or rate limiting")
	}

	return newGRPCServer(ctx, registerAPIService).Serve(lis)
}

// newGRPCServer builds the native gRPC server with the production interceptor
// chain. register adds the API services (a parameter so tests can substitute
// their own).
func newGRPCServer(ctx context.Context, register func(context.Context, *grpc.Server)) *grpc.Server {
	grpcServer := grpc.NewServer(grpcServerOptions()...)
	//serviceName: grpc.health.v1.Health
	grpc_health_v1.RegisterHealthServer(grpcServer, health.NewServer())
	register(ctx, grpcServer)
	grpc_prometheus.EnableHandlingTimeHistogram()
	grpc_prometheus.Register(grpcServer)
	if config.Default.Server.GrpcReflectionEnabled() {
		reflection.Register(grpcServer)
	}
	return grpcServer
}

// playgroundHandler serves the GraphQL playground page.
func playgroundHandler(templates embed.FS) (http.Handler, error) {
	tmpl, err := template.ParseFS(templates, "templates/graphql-playground.html")
	if err != nil {
		return nil, err
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmpl.Execute(w, nil); err != nil {
			log.Printf("playground: %v", err)
		}
	}), nil
}

// newHTTPMux wires the public routes. api and graphql are the unguarded
// handlers; this is where authentication and rate limiting are applied to them.
func newHTTPMux(api, graphql, playground, docs http.Handler, limiter *auth.Limiter) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/graphql", instrument("graphql", recoverHTTP(auth.NewGraphQLMiddleware(limiter, playground)(graphql))))
	mux.Handle("/docs/", instrument("docs", http.StripPrefix("/docs/", docs)))
	mux.HandleFunc("/healthz", healthzHandler)
	mux.Handle("/", instrument("api", recoverHTTP(auth.NewRESTMiddleware(limiter)(api))))
	mux.Handle("/metrics", promhttp.Handler())
	return mux
}

// StartGRPCProxyService starts the GRPC API Proxy service
func StartGRPCProxyService(templates embed.FS) error {
	gwmux := runtime.NewServeMux(runtime.WithErrorHandler(gatewayErrorHandler))
	ctx := context.Background()
	if err := registerProxyAPIService(ctx, gwmux); err != nil {
		return err
	}

	playground, err := playgroundHandler(templates)
	if err != nil {
		return err
	}
	// Authentication and rate limiting happen in front of this mux (see
	// newHTTPMux), so it carries no middlewares of its own.
	graphqlMux := graphqlruntime.NewServeMux()
	if err := registerGraphQLAPIService(ctx, graphqlMux); err != nil {
		return err
	}

	fsys, err := fs.Sub(DocsHTML, "docs-html")
	if err != nil {
		log.Fatal(err)
	}
	limiter := auth.NewLimiter(auth.LimitsFromConfig())
	limits := limiter.Limits()
	log.Printf("rate limit: issuer=%d/min ip.enabled=%v ip=%d/min ip.header=%s",
		limits.IssuerPerMinute, limits.IPEnabled, limits.IPPerMinute, limits.IPHeader)
	mux := newHTTPMux(gwmux, graphqlMux, playground, http.FileServer(http.FS(fsys)), limiter)

	port := fmt.Sprintf(":%d", config.Default.Server.HTTPAPIPort)
	return http.ListenAndServe(port, mux)
}

// healthzHandler is an unauthenticated LB probe: pings the DB and returns 200/503.
// No Prometheus instrumentation so high-frequency probes don't pollute /metrics.
func healthzHandler(w http.ResponseWriter, r *http.Request) {
	gdb := db.DB()
	if gdb == nil {
		http.Error(w, "db not initialized", http.StatusServiceUnavailable)
		return
	}
	sqlDB, err := gdb.DB()
	if err != nil {
		http.Error(w, "db unavailable", http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(ctx); err != nil {
		http.Error(w, "db ping failed", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}
