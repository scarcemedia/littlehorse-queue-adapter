package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/littlehorse-enterprises/littlehorse/sdk-go/lhproto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type taskClient interface {
	CountTaskRun(context.Context, *lhproto.CountTaskRunRequest, ...grpc.CallOption) (*lhproto.Count, error)
	GetTaskDef(context.Context, *lhproto.TaskDefId, ...grpc.CallOption) (*lhproto.TaskDef, error)
}

type adapter struct {
	cfg    config
	client taskClient
	log    *slog.Logger
	slots  chan struct{}
	ready  atomic.Bool
}

var errInvalidCount = errors.New("invalid count response")
var errCapacity = errors.New("upstream capacity exhausted")

func newAdapter(cfg config, client taskClient, logger *slog.Logger) *adapter {
	return &adapter{cfg: cfg, client: client, log: logger, slots: make(chan struct{}, cfg.maxConcurrent)}
}

func (a *adapter) initialize(ctx context.Context) error {
	for alias, taskDef := range a.cfg.queues {
		definition, err := boundedRPC(ctx, a.cfg.rpcTimeout, a.slots, func(ctx context.Context) (*lhproto.TaskDef, error) {
			return a.client.GetTaskDef(ctx, &lhproto.TaskDefId{Name: taskDef})
		})
		if err != nil {
			return fmt.Errorf("queue %s: GetTaskDef failed (%s)", alias, failureReason(err))
		}
		if definition == nil || definition.GetId().GetName() != taskDef {
			return fmt.Errorf("queue %s: invalid GetTaskDef response", alias)
		}
		if _, err := a.count(ctx, taskDef); err != nil {
			return fmt.Errorf("queue %s: CountTaskRun failed (%s)", alias, failureReason(err))
		}
	}
	a.ready.Store(true)
	return nil
}

func (a *adapter) count(ctx context.Context, taskDef string) (int64, error) {
	result, err := boundedRPC(ctx, a.cfg.rpcTimeout, a.slots, func(ctx context.Context) (*lhproto.Count, error) {
		return a.client.CountTaskRun(ctx, &lhproto.CountTaskRunRequest{
			TaskDefName: taskDef,
			Status:      lhproto.TaskStatus_TASK_SCHEDULED,
		})
	})
	if err != nil {
		return 0, err
	}
	if result == nil || result.Value < 0 {
		return 0, errInvalidCount
	}
	return result.Value, nil
}

func (a *adapter) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !a.ready.Load() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /queues/{alias}", a.queue)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

func (a *adapter) queue(w http.ResponseWriter, r *http.Request) {
	alias := r.PathValue("alias")
	taskDef, ok := a.cfg.queues[alias]
	if !ok {
		http.NotFound(w, r)
		return
	}
	depth, err := a.count(r.Context(), taskDef)
	if err != nil {
		if errors.Is(err, errCapacity) {
			http.Error(w, "upstream capacity exhausted", http.StatusServiceUnavailable)
			return
		}
		a.log.Warn("LittleHorse count failed", "queue", alias, "reason", failureReason(err))
		code := http.StatusBadGateway
		switch failureReason(err) {
		case "DeadlineExceeded":
			code = http.StatusGatewayTimeout
		case "Canceled", "Unavailable", "ResourceExhausted":
			code = http.StatusServiceUnavailable
		}
		http.Error(w, "upstream query failed", code)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(struct {
		QueueDepth int64 `json:"queueDepth"`
	}{QueueDepth: depth}); err != nil {
		a.log.Debug("HTTP response write failed", "queue", alias)
	}
}

func boundedRPC[T any](ctx context.Context, timeout time.Duration, slots chan struct{}, call func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	select {
	case slots <- struct{}{}:
	default:
		return zero, errCapacity
	}
	type result struct {
		value T
		err   error
	}
	finished := make(chan result, 1)
	// SDK OAuth refresh ignores RPC cancellation and serializes token acquisition.
	// Keep its slot until the SDK returns, even if the HTTP caller already left.
	go func() {
		value, err := call(ctx)
		<-slots
		finished <- result{value, err}
	}()
	select {
	case out := <-finished:
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		return out.value, out.err
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

func failureReason(err error) string {
	switch {
	case errors.Is(err, errInvalidCount):
		return "InvalidCount"
	case errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded.String()
	case errors.Is(err, context.Canceled):
		return codes.Canceled.String()
	default:
		return status.Code(err).String()
	}
}
