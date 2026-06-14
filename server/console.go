// Copyright 2018 The Nakama Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"time"

	"github.com/gofrs/uuid/v5"
	"github.com/gorilla/handlers"
	"github.com/gorilla/mux"
	grpcgw "github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/heroiclabs/nakama/v3/console"
	"github.com/heroiclabs/nakama/v3/internal/satori"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
)

var _ http.ResponseWriter = (*statusCheckResponseWriter)(nil)

// statusCheckResponseWriter captures the HTTP status code written by handlers,
// used by the audit-log middleware to decide whether to record the operation.
type statusCheckResponseWriter struct {
	w          http.ResponseWriter
	statusCode int
}

func (s *statusCheckResponseWriter) Header() http.Header {
	return s.w.Header()
}

func (s *statusCheckResponseWriter) Write(bytes []byte) (int, error) {
	return s.w.Write(bytes)
}

func (s *statusCheckResponseWriter) WriteHeader(statusCode int) {
	s.statusCode = statusCode
	s.w.WriteHeader(statusCode)
}

// Context keys used by Console auth middleware to propagate the authenticated
// user's identity through the request context.
type ctxConsoleUserIdKey struct{}
type ctxConsoleUsernameKey struct{}
type ctxConsoleEmailKey struct{}
type ctxConsoleUserAclKey struct{}

// ConsoleServer holds all dependencies required to serve the admin Console UI,
// its gRPC API, and the HTTP gateway that fronts it.
type ConsoleServer struct {
	console.UnimplementedConsoleServer
	logger               *zap.Logger
	db                   *sql.DB
	config               Config
	tracker              Tracker
	router               MessageRouter
	streamManager        StreamManager
	metrics              Metrics
	sessionCache         SessionCache
	sessionRegistry      SessionRegistry
	consoleSessionCache  SessionCache
	loginAttemptCache    LoginAttemptCache
	statusRegistry       StatusRegistry
	matchRegistry        MatchRegistry
	statusHandler        StatusHandler
	storageIndex         StorageIndex
	runtimeInfo          *RuntimeInfo
	configWarnings       map[string]string
	serverVersion        string
	ctxCancelFn          context.CancelFunc
	runtime              *Runtime
	grpcServer           *grpc.Server
	grpcGatewayServer    *http.Server
	leaderboardCache     LeaderboardCache
	leaderboardRankCache LeaderboardRankCache
	leaderboardScheduler LeaderboardScheduler
	api                  *ApiServer
	rpcMethodCache       *rpcReflectCache
	cookie               string
	httpClient           *http.Client
	satori               *satori.SatoriClient
}

// StartConsoleServer bootstraps the Console subsystem. The startup sequence is:
//
//  1. Build the gRPC server (interceptors: trace-id → auth → audit).
//  2. Construct the ConsoleServer and register it on the gRPC server.
//  3. Start the gRPC listener (background goroutine).
//  4. Build the gRPC-Gateway that proxies HTTP → gRPC.
//  5. Register Console HTTP routes (storage import, IAP callbacks, pprof, custom handlers).
//  6. Mount the gateway behind compression / max-body-size middleware.
//  7. Apply CORS and start the HTTP server (background goroutine).
//  8. Launch the background storage-collections refresher.
func StartConsoleServer(logger *zap.Logger, startupLogger *zap.Logger, db *sql.DB, config Config, tracker Tracker, router MessageRouter, streamManager StreamManager, metrics Metrics, sessionRegistry SessionRegistry, sessionCache SessionCache, consoleSessionCache SessionCache, loginAttemptCache LoginAttemptCache, statusRegistry StatusRegistry, statusHandler StatusHandler, runtimeInfo *RuntimeInfo, matchRegistry MatchRegistry, configWarnings map[string]string, serverVersion string, leaderboardCache LeaderboardCache, leaderboardRankCache LeaderboardRankCache, leaderboardScheduler LeaderboardScheduler, storageIndex StorageIndex, api *ApiServer, runtime *Runtime, cookie string) *ConsoleServer {
	// ----------------------------------------------------------------
	// 1. Build the gRPC server with its interceptor chain.
	// ----------------------------------------------------------------
	gatewayTimeoutStr := consoleGatewayTimeout(config)
	grpcServer := newConsoleGrpcServer(logger, config, consoleSessionCache, loginAttemptCache, db)

	ctx, ctxCancelFn := context.WithCancel(context.Background())

	// ----------------------------------------------------------------
	// 2. Construct ConsoleServer.
	// ----------------------------------------------------------------
	satoriClient := newConsoleSatoriClient(ctx, logger, config)
	s := &ConsoleServer{
		logger:               logger,
		db:                   db,
		config:               config,
		tracker:              tracker,
		router:               router,
		streamManager:        streamManager,
		metrics:              metrics,
		sessionRegistry:      sessionRegistry,
		sessionCache:         sessionCache,
		consoleSessionCache:  consoleSessionCache,
		loginAttemptCache:    loginAttemptCache,
		statusRegistry:       statusRegistry,
		matchRegistry:        matchRegistry,
		statusHandler:        statusHandler,
		configWarnings:       configWarnings,
		serverVersion:        serverVersion,
		ctxCancelFn:          ctxCancelFn,
		runtime:              runtime,
		grpcServer:           grpcServer,
		runtimeInfo:          runtimeInfo,
		leaderboardCache:     leaderboardCache,
		leaderboardRankCache: leaderboardRankCache,
		leaderboardScheduler: leaderboardScheduler,
		storageIndex:         storageIndex,
		api:                  api,
		cookie:               cookie,
		httpClient:           &http.Client{Timeout: 5 * time.Second},
		satori:               satoriClient,
	}

	if err := s.initRpcMethodCache(); err != nil {
		startupLogger.Fatal("Console server failed to initialize rpc method reflection cache", zap.Error(err))
	}

	// ----------------------------------------------------------------
	// 3. Register the Console gRPC service and start its listener.
	// ----------------------------------------------------------------
	console.RegisterConsoleServer(grpcServer, s)
	startupLogger.Info("Starting Console server for gRPC requests", zap.Int("port", config.GetConsole().Port-3))
	go func() {
		listener, err := net.Listen("tcp", fmt.Sprintf("%v:%d", config.GetConsole().Address, config.GetConsole().Port-3))
		if err != nil {
			startupLogger.Fatal("Console server listener failed to start", zap.Error(err))
		}
		if err := grpcServer.Serve(listener); err != nil {
			startupLogger.Fatal("Console server listener failed", zap.Error(err))
		}
	}()

	// ----------------------------------------------------------------
	// 4. Build the gRPC-Gateway (HTTP → gRPC proxy).
	// ----------------------------------------------------------------
	grpcGateway := newConsoleGateway()
	dialOpts := consoleGatewayDialOpts(config)
	if err := registerConsoleGatewayHandler(ctx, grpcGateway, config, dialOpts); err != nil {
		startupLogger.Fatal("Console server gateway registration failed", zap.Error(err))
	}

	// ----------------------------------------------------------------
	// 5. Register Console HTTP routes on the gateway router.
	// ----------------------------------------------------------------
	grpcGatewayRouter := mux.NewRouter()
	registerConsoleRoutes(grpcGatewayRouter, logger, db, config, s.importStorage, runtime)
	registerCustomConsoleHandlers(grpcGatewayRouter, logger, config, sessionCache, loginAttemptCache, db, runtime)
	mountConsoleGateway(grpcGatewayRouter, grpcGateway, config, gatewayTimeoutStr)

	if err := registerDashboardHandlers(logger, grpcGatewayRouter); err != nil {
		startupLogger.Fatal("Console dashboard registration failed", zap.Error(err))
	}

	// ----------------------------------------------------------------
	// 6. Apply CORS and start the HTTP server.
	// ----------------------------------------------------------------
	handlerWithCORS := handlers.CORS(
		handlers.AllowedHeaders([]string{"Authorization", "Content-Type", "User-Agent"}),
		handlers.AllowedOrigins([]string{"*"}),
		handlers.AllowedMethods([]string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch}),
	)(grpcGatewayRouter)

	s.grpcGatewayServer = newConsoleHTTPServer(config, handlerWithCORS)
	startupLogger.Info("Starting Console server gateway for HTTP requests", zap.Int("port", config.GetConsole().Port))
	go func() {
		if err := s.grpcGatewayServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			startupLogger.Fatal("Console server gateway listener failed", zap.Error(err))
		}
	}()

	// ----------------------------------------------------------------
	// 7. Launch background tasks.
	// ----------------------------------------------------------------
	startStorageCollectionsRefresher(ctx, s)

	return s
}

// Stop gracefully shuts down the Console HTTP gateway and gRPC server.
func (s *ConsoleServer) Stop() {
	s.ctxCancelFn()
	// 1. Stop GRPC Gateway server first as it sits above GRPC server.
	if err := s.grpcGatewayServer.Shutdown(context.Background()); err != nil {
		s.logger.Error("Console server gateway listener shutdown failed", zap.Error(err))
	}
	// 2. Stop GRPC server.
	s.grpcServer.GracefulStop()
}

// ---------------------------------------------------------------------------
// Small helpers used only during Console startup
// ---------------------------------------------------------------------------

// consoleGatewayTimeout computes the gRPC-Gateway context timeout string so
// that the gateway deadline sits just under the HTTP idle timeout.
func consoleGatewayTimeout(config Config) string {
	if config.GetConsole().IdleTimeoutMs > 500 {
		return fmt.Sprintf("%vm", config.GetConsole().IdleTimeoutMs-500)
	}
	return fmt.Sprintf("%vm", config.GetConsole().IdleTimeoutMs)
}

// newConsoleSatoriClient creates a Satori analytics client when the
// configuration provides a server key, or returns nil otherwise.
func newConsoleSatoriClient(ctx context.Context, logger *zap.Logger, config Config) *satori.SatoriClient {
	if config.GetSatori().ServerKey == "" {
		return nil
	}
	return satori.NewSatoriClient(
		ctx, logger,
		config.GetSatori().Url,
		config.GetSatori().ApiKeyName,
		config.GetSatori().ApiKey,
		config.GetSatori().ServerKey,
		config.GetSatori().SigningKey,
		config.GetSession().TokenExpirySec,
		int64(config.GetSatori().HttpTimeoutMs),
		int64(config.GetSatori().CacheTTLSec),
		false,
		config.GetSatori().CacheMode,
		config.GetSatori().RetryCount,
	)
}

// newConsoleGrpcServer builds the gRPC server with the Console interceptor
// chain: trace-id injection → authentication → audit logging.
func newConsoleGrpcServer(logger *zap.Logger, config Config, consoleSessionCache SessionCache, loginAttemptCache LoginAttemptCache, db *sql.DB) *grpc.Server {
	return grpc.NewServer(
		grpc.MaxRecvMsgSize(int(config.GetConsole().MaxMessageSizeBytes)),
		grpc.ChainUnaryInterceptor(
			func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				ctx = context.WithValue(ctx, ctxTraceId{}, uuid.Must(uuid.NewV4()).String())
				return handler(ctx, req)
			},
			consoleAuthInterceptor(logger, config, consoleSessionCache, loginAttemptCache),
			consoleAuditLogInterceptor(logger, db),
		),
	)
}

// newConsoleGateway creates the gRPC-Gateway ServeMux configured with the
// JSON marshaler options used by the Console API.
func newConsoleGateway() *grpcgw.ServeMux {
	return grpcgw.NewServeMux(
		grpcgw.WithUnescapingMode(grpcgw.UnescapingModeAllExceptReserved),
		grpcgw.WithMarshalerOption(grpcgw.MIMEWildcard, &grpcgw.HTTPBodyMarshaler{
			Marshaler: &grpcgw.JSONPb{
				MarshalOptions: protojson.MarshalOptions{
					UseProtoNames:   true,
					UseEnumNumbers:  true,
					EmitUnpopulated: true,
				},
				UnmarshalOptions: protojson.UnmarshalOptions{
					DiscardUnknown: true,
				},
			},
		}),
	)
}

// consoleGatewayDialOpts returns the gRPC dial options used by the gateway to
// connect to the local Console gRPC server.
func consoleGatewayDialOpts(config Config) []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(int(config.GetConsole().MaxMessageSizeBytes)),
			grpc.MaxCallRecvMsgSize(math.MaxInt32),
		),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
}

// registerConsoleGatewayHandler connects the gRPC-Gateway to the Console gRPC
// server using the dial address derived from the Console configuration.
func registerConsoleGatewayHandler(ctx context.Context, gw *grpcgw.ServeMux, config Config, dialOpts []grpc.DialOption) error {
	dialAddr := fmt.Sprintf("127.0.0.1:%d", config.GetConsole().Port-3)
	if config.GetConsole().Address != "" {
		dialAddr = fmt.Sprintf("%v:%d", config.GetConsole().Address, config.GetConsole().Port-3)
	}
	return console.RegisterConsoleHandlerFromEndpoint(ctx, gw, dialAddr, dialOpts)
}

// newConsoleHTTPServer builds the net/http server that fronts the Console
// gateway, using the timeout values from the Console configuration.
func newConsoleHTTPServer(config Config, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:         fmt.Sprintf("%v:%d", config.GetConsole().Address, config.GetConsole().Port),
		ReadTimeout:  time.Millisecond * time.Duration(int64(config.GetConsole().ReadTimeoutMs)),
		WriteTimeout: time.Millisecond * time.Duration(int64(config.GetConsole().WriteTimeoutMs)),
		IdleTimeout:  time.Millisecond * time.Duration(int64(config.GetConsole().IdleTimeoutMs)),
		Handler:      handler,
	}
}
