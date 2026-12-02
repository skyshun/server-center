package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"server-center/agent/internal/boltstore"
	"server-center/agent/internal/client"
	"server-center/agent/internal/collector"
	"server-center/agent/internal/config"
	"server-center/agent/internal/cronrunner"
	"server-center/agent/internal/logmgr"
	"server-center/agent/internal/procmgr"
	"server-center/agent/internal/upgrader"
	"server-center/pkg/processdriver/mock"
	"server-center/pkg/processdriver/supervisor"
	"server-center/pkg/processdriver/systemd"
	"server-center/pkg/version"
)

func main() {
	var (
		configPath  string
		showVersion bool
	)
	flag.StringVar(&configPath, "config", "", "path to agent.yaml configuration file")
	flag.BoolVar(&showVersion, "version", false, "print version and exit")
	flag.Parse()

	if showVersion {
		fmt.Println(version.String())
		return
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		log.Fatalf("[agent] load config failed: %v", err)
	}

	store, err := boltstore.Open(cfg.Storage.BoltPath)
	if err != nil {
		log.Fatalf("[agent] open boltstore (%s) failed: %v", cfg.Storage.BoltPath, err)
	}
	defer store.Close()

	pm := procmgr.New()
	if cfg.Supervisor.Enabled {
		pm.Register(supervisor.New(supervisor.Config{
			SocketPath: cfg.Supervisor.SocketPath,
			ConfDir:    cfg.Supervisor.ConfDir,
			Username:   cfg.Supervisor.Username,
			Password:   cfg.Supervisor.Password,
		}))
	}
	if cfg.Systemd.Enabled {
		pm.Register(systemd.New(systemd.Config{
			UnitDir:    cfg.Systemd.UnitDir,
			UnitPrefix: cfg.Systemd.UnitPrefix,
			UseUserBus: cfg.Systemd.UseUserBus,
		}))
	}

	var mockDrv *mock.MockDriver
	if cfg.Mock.Enabled {
		mockDrv, err = mock.New(mock.Options{
			LogDir:      cfg.Mock.LogDir,
			ConfDir:     cfg.Mock.ConfDir,
			LogInterval: time.Duration(cfg.Mock.LogIntervalMs) * time.Millisecond,
		})
		if err != nil {
			log.Fatalf("[agent] init mock driver failed: %v", err)
		}
		defer mockDrv.Close()
		pm.Register(mockDrv)
	}

	col := collector.New(cfg.Node.DiskPath, cfg.Node.HostnameOverride)
	lm := logmgr.New(logmgr.Options{
		MaxStreams: cfg.LogTail.MaxStreams,
		IdleTTL:    cfg.LogTail.IdleTTL(),
		Resolver:   pm,
	})
	defer lm.StopAll()

	cronRunner, err := cronrunner.New(cronrunner.Options{
		Store: store,
	})
	if err != nil {
		log.Fatalf("[agent] init cronrunner failed: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	upg := upgrader.New(upgrader.Options{
		OnRestart: func() {
			log.Printf("[agent] self-upgrade complete; exiting cleanly for systemd restart")
			stop()
		},
	})

	agentClient, err := client.New(client.Options{
		Config:         cfg,
		Store:          store,
		Collector:      col,
		ProcMgr:        pm,
		LogMgr:         lm,
		CronHandler:    cronRunner,
		UpgradeHandler: upg,
	})
	if err != nil {
		log.Fatalf("[agent] init client failed: %v", err)
	}

	// Start autonomous local CronRunner immediately from bbolt snapshot (independent of Center connectivity).
	if err := cronRunner.Start(ctx); err != nil {
		log.Fatalf("[agent] start cronrunner failed: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := cronRunner.Stop(stopCtx); err != nil {
			log.Printf("[agent] cronrunner stop warning: %v", err)
		}
	}()

	log.Printf("[agent] starting server-agent (%s) -> center=%s drivers=%v", version.Version, cfg.Center.GRPCAddr, pm.AvailableDrivers(ctx))
	if err := agentClient.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("[agent] exited with error: %v", err)
	}
	log.Printf("[agent] shutdown complete")
}
