package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"server-center/center/internal/alertengine"
	"server-center/center/internal/audit"
	"server-center/center/internal/auth"
	"server-center/center/internal/config"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/grpcserver"
	"server-center/center/internal/httpapi"
	"server-center/center/internal/logbroker"
	"server-center/center/internal/model"
	"server-center/center/internal/queue"
	"server-center/center/internal/rbac"
	"server-center/center/internal/release"
	"server-center/center/internal/scheduler"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
	"server-center/pkg/transport"
	"server-center/pkg/version"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

func main() {
	var (
		configPath  string
		showVersion bool
	)
	flag.StringVar(&configPath, "config", "", "path to center.yaml configuration file")
	flag.BoolVar(&showVersion, "version", false, "print version and exit")
	flag.Parse()

	if showVersion {
		fmt.Println(version.String())
		return
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		log.Fatalf("[center] load config failed: %v", err)
	}
	if cfg.Auth.JWTSecret == "sc-dev-jwt-secret-change-in-production" || cfg.Auth.MasterKey == "sc-dev-master-key-change-in-production" {
		log.Printf("[center] WARNING: using default dev JWT/MasterKey; configure SC_JWT_SECRET and SC_MASTER_KEY in .env or environment before production use")
	}

	st, err := store.Open(cfg.Database.Driver, cfg.Database.DSN)
	if err != nil {
		log.Fatalf("[center] init database (%s) failed: %v", cfg.Database.Driver, err)
	}
	defer st.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := st.SeedDefaults(ctx, cfg.Auth.DefaultAdminUser, cfg.Auth.DefaultAdminPassword, cfg.Auth.DefaultBootstrapToken); err != nil {
		log.Fatalf("[center] seed default admin/token failed: %v", err)
	}

	authMgr := auth.NewManager(cfg.Auth.JWTSecret, cfg.Auth.TokenTTL())
	hub := eventhub.New(eventhub.DefaultSubscriberChanSize)
	sessMgr := session.NewManager(st, hub, log.Default())
	broker := logbroker.New(sessMgr, logbroker.DefaultSubscriberChanSize)

	alertEng := alertengine.New(alertengine.Options{
		Store:     st,
		Hub:       hub,
		MasterKey: cfg.Auth.MasterKey,
		Logger:    log.Default(),
	})
	sessMgr.SetNodeOfflineHook(func(node *model.Node) {
		alertEng.EvaluateNodeOffline(context.Background(), node)
	})

	sessMgr.StartOfflineSweeper(ctx, cfg.Heartbeat.OfflineThreshold(), cfg.Heartbeat.SweepInterval(), broker.HandleNodeDisconnect)

	cronSched := scheduler.New(st, sessMgr, hub, log.Default())
	if err := cronSched.Start(ctx); err != nil {
		log.Fatalf("[center] start cron scheduler failed: %v", err)
	}

	grpcImpl := grpcserver.New(cfg, st, authMgr, sessMgr, hub, broker, log.Default())
	grpcImpl.SetCronSyncer(cronSched)
	grpcImpl.SetAlertEvaluator(alertEng)

	var grpcOpts []grpc.ServerOption
	if cfg.Server.GRPCTLS.Enabled {
		tlsCfg, err := transport.BuildServerTLSConfig(cfg.Server.GRPCTLS)
		if err != nil {
			log.Fatalf("[center] load grpc tls failed: %v", err)
		}
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}
	grpcSrv := grpc.NewServer(grpcOpts...)
	scv1.RegisterNodeControlServiceServer(grpcSrv, grpcImpl)
	scv1.RegisterNodeTelemetryServiceServer(grpcSrv, grpcImpl)

	// Separate gRPC server without inner TLS for /grpc-ws (TLS terminates at outer HTTPS/WSS proxy).
	wsGrpcSrv := grpc.NewServer()
	scv1.RegisterNodeControlServiceServer(wsGrpcSrv, grpcImpl)
	scv1.RegisterNodeTelemetryServiceServer(wsGrpcSrv, grpcImpl)
	wsLn := transport.NewWSListener("grpc-ws")
	defer wsLn.Close()

	go func() {
		if err := wsGrpcSrv.Serve(wsLn); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Printf("[center] grpc-ws serve stopped: %v", err)
		}
	}()

	grpcLn, err := net.Listen("tcp", cfg.Server.GRPCAddr)
	if err != nil {
		log.Fatalf("[center] listen gRPC %s failed: %v", cfg.Server.GRPCAddr, err)
	}
	go func() {
		log.Printf("[center] gRPC listening on %s (tls=%v)", cfg.Server.GRPCAddr, cfg.Server.GRPCTLS.Enabled)
		if err := grpcSrv.Serve(grpcLn); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Fatalf("[center] gRPC serve error: %v", err)
		}
	}()

	rbacEnforcer := rbac.New(st)
	auditRecorder := audit.New(st, hub)
	oidcProvider := auth.NewOIDCProvider(cfg.Auth.OIDC, nil)
	releaseMgr := release.NewManager(release.Options{
		Store:         st,
		Sessions:      sessMgr,
		ReleasesDir:   cfg.Server.ReleasesDir,
		PublicBaseURL: cfg.Server.PublicBaseURL,
		SigningKey:    cfg.Auth.MasterKey,
	})
	queueMgr := queue.NewManager(queue.Options{
		Store:       st,
		Hub:         hub,
		MasterKey:   cfg.Auth.MasterKey,
		AlertEngine: alertEng,
		Logger:      log.Default(),
	})
	queueMgr.StartBacklogMonitor(ctx, 30*time.Second)
	defer queueMgr.Close()

	router := httpapi.NewRouter(httpapi.Dependencies{
		Config:         cfg,
		Store:          st,
		Auth:           authMgr,
		OIDC:           oidcProvider,
		Sessions:       sessMgr,
		Hub:            hub,
		LogBroker:      broker,
		Scheduler:      cronSched,
		AlertEngine:    alertEng,
		QueueManager:   queueMgr,
		ReleaseManager: releaseMgr,
		RBAC:           rbacEnforcer,
		Audit:          auditRecorder,
		WSListener:     wsLn,
	})

	httpSrv := &http.Server{
		Addr:              cfg.Server.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("[center] HTTP/SSE/UI listening on %s (version=%s, db=%s)", cfg.Server.HTTPAddr, version.Version, cfg.Database.Driver)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[center] HTTP serve error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("[center] shutting down gracefully...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = cronSched.Stop(shutdownCtx)
	_ = httpSrv.Shutdown(shutdownCtx)
	grpcSrv.GracefulStop()
	wsGrpcSrv.GracefulStop()
	log.Printf("[center] shutdown complete")
}
