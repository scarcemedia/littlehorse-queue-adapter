package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/littlehorse-enterprises/littlehorse/sdk-go/lhproto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRunRejectsIncompatibleServer(t *testing.T) {
	startSDKServer(t, sdkServer{count: func(context.Context, *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
		return nil, status.Error(codes.Unimplemented, "private")
	}})
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("queues:\n  - alias: image-resizes\n    taskDef: resize-image\n"), 0600); err != nil {
		t.Fatal(err)
	}
	err := run(context.Background(), path, "127.0.0.1:0", slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err == nil || !strings.Contains(err.Error(), "CountTaskRun failed (Unimplemented)") {
		t.Fatalf("expected incompatible server error, got %v", err)
	}
}

func TestGracefulShutdownDrainsRequests(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	client := fakeClient{count: func(ctx context.Context, _ *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
		close(entered)
		select {
		case <-release:
			return &lhproto.Count{Value: 5}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	cfg := testConfig()
	cfg.rpcTimeout = 3 * time.Second
	a := newAdapter(cfg, client, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	a.ready.Store(true)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- a.serve(ctx, listener) }()
	response := make(chan int, 1)
	go func() {
		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + listener.Addr().String() + "/queues/image-resizes")
		if err != nil {
			response <- 0
			return
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		response <- resp.StatusCode
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("request did not start")
	}
	cancel()
	deadline := time.After(2 * time.Second)
	for a.ready.Load() {
		select {
		case <-deadline:
			t.Fatal("shutdown did not clear readiness")
		case <-time.After(time.Millisecond):
		}
	}
	select {
	case err := <-served:
		t.Fatalf("server exited before draining: %v", err)
	default:
	}
	close(release)
	if code := <-response; code != 200 {
		t.Fatalf("in-flight request was not allowed to finish: HTTP=%d", code)
	}
	select {
	case err := <-served:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not shut down")
	}
}
