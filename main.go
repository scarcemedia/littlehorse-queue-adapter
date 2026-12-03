package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/littlehorse-enterprises/littlehorse/sdk-go/lhproto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to queue configuration YAML")
	address := flag.String("listen", ":8080", "HTTP listen address")
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *configPath, *address, logger); err != nil {
		logger.Error("adapter stopped with error", "reason", err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, configPath, address string, logger *slog.Logger) error {
	file, err := os.Open(configPath)
	if err != nil {
		return errors.New("configuration file is not readable")
	}
	cfg, err := loadConfig(file)
	_ = file.Close()
	if err != nil {
		return err
	}
	logger.Info("starting adapter", "queue_count", len(cfg.queues), "rpc_timeout", cfg.rpcTimeout.String(), "max_concurrent_requests", cfg.maxConcurrent)
	client, conn, err := connect(cfg)
	if err != nil {
		return err
	}
	defer func() {
		if err := conn.Close(); err != nil {
			logger.Warn("LittleHorse connection close failed")
		}
	}()
	a := newAdapter(cfg, client, logger)
	_, err = boundedRPC(ctx, cfg.rpcTimeout, a.slots, func(ctx context.Context) (*lhproto.LittleHorseVersion, error) {
		return client.GetServerVersion(ctx, &emptypb.Empty{})
	})
	if err != nil {
		if ctx.Err() != nil {
			logger.Info("startup canceled; stopping adapter")
			return nil
		}
		return fmt.Errorf("LittleHorse connection check failed (%s)", failureReason(err))
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return errors.New("could not bind HTTP listen address")
	}
	return a.serve(ctx, listener)
}

func (a *adapter) serve(ctx context.Context, listener net.Listener) error {
	// Termination stops acceptance first; active requests keep their RPC deadlines.
	requestCtx, cancelRequests := context.WithCancel(context.Background())
	defer cancelRequests()
	server := &http.Server{
		Handler:           a.handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      a.cfg.rpcTimeout + time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    8 << 10,
		BaseContext:       func(net.Listener) context.Context { return requestCtx },
	}
	defer server.Close()
	finished := make(chan error, 1)
	a.ready.Store(true)
	go func() { finished <- server.Serve(listener) }()
	a.log.Info("HTTP server ready")
	select {
	case err := <-finished:
		a.ready.Store(false)
		if !errors.Is(err, http.ErrServerClosed) {
			return errors.New("HTTP server failed")
		}
		return nil
	case <-ctx.Done():
		a.ready.Store(false)
		a.log.Info("shutdown started")
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), a.cfg.rpcTimeout+5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		cancelRequests()
		return errors.New("HTTP shutdown drain deadline exceeded")
	}
	a.log.Info("shutdown complete")
	return nil
}
