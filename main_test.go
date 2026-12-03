package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/littlehorse-enterprises/littlehorse/sdk-go/lhproto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRunServesWhenCountRPCFails(t *testing.T) {
	startSDKServer(t, sdkServer{count: func(context.Context, *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
		return nil, status.Error(codes.Unimplemented, "private")
	}})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("queues:\n  - alias: image-resizes\n    taskDef: resize-image\n"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	stopped := make(chan struct{})
	var runErr error
	go func() {
		defer close(stopped)
		runErr = run(ctx, path, address, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	}()
	defer func() {
		cancel()
		<-stopped
	}()

	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	httpClient := &http.Client{}
	defer httpClient.CloseIdleConnections()
	for _, request := range []struct {
		path string
		code int
	}{
		{"/readyz", http.StatusOK},
		{"/queues/image-resizes", http.StatusBadGateway},
	} {
		for {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+request.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			res, err := httpClient.Do(req)
			if err == nil {
				res.Body.Close()
				if res.StatusCode != request.code {
					t.Fatalf("%s: HTTP=%d want=%d", request.path, res.StatusCode, request.code)
				}
				break
			}
			select {
			case <-stopped:
				t.Fatalf("adapter exited before serving HTTP: %v", runErr)
			case <-ctx.Done():
				t.Fatalf("adapter did not serve HTTP: %v", err)
			case <-tick.C:
			}
		}
	}
	cancel()
	<-stopped
	if runErr != nil {
		t.Fatal(runErr)
	}
}

func TestRunRejectsUnreachableLittleHorse(t *testing.T) {
	setLHEnv(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	t.Setenv("LHC_API_HOST", "127.0.0.1")
	t.Setenv("LHC_API_PORT", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("rpcTimeout: 50ms\nqueues:\n  - alias: image-resizes\n    taskDef: resize-image\n"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err = run(ctx, path, "127.0.0.1:0", slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err == nil || !strings.Contains(err.Error(), "LittleHorse connection check failed (DeadlineExceeded)") {
		t.Fatalf("expected connection timeout, got %v", err)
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
