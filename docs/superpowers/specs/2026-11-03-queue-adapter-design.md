# LittleHorse queue adapter design

Approved direction: use the official LittleHorse Go SDK pinned to v1.3.1 and expose
its eventually consistent `CountTaskRun(task_def_name, TASK_SCHEDULED)` result.
The API first appeared in server/root Go module v1.2.0. Source inspection of
v1.3.1 found broad default count-RPC ACL requirements and possible retry
undercounting; document these rather than compensate with scans or counters.

One process serves one explicitly configured tenant. A strict JSON file contains
an array of alias/TaskDef pairs, RPC timeout (default 2s), and maximum concurrent
upstream requests (default 8). Use the SDK's LHC environment configuration for
endpoint, TLS/mTLS and headless OAuth client credentials. Reject incomplete or
silently ignored connection settings before constructing the SDK connection.

At initialization, check each TaskDef with GetTaskDef and probe CountTaskRun with
bounded deadlines. Fail initialization on missing definitions, permission errors,
unsupported APIs or invalid counts. Health/readiness probes never call upstream.
Each GET /queues/{alias} performs one count RPC, with HTTP cancellation and a
bounded deadline. A full semaphore returns 503 immediately. Never cache counts,
retry at the application level or translate upstream errors into zero. Return
sanitized non-2xx failures and Cache-Control: no-store. Reuse a single SDK client
and connection; drain HTTP work within a bounded shutdown interval before closing
the connection. Use JSON slog logging and log safe error classifications only.

Provide a non-root multi-stage image, namespace-separated Kubernetes/KEDA examples,
and README guidance on semantics, network boundaries and safe worker draining.
CI runs standard Go checks and publishes linux/amd64 images to
docker.custenborder.com/scarcemedia/littlehorse-queue-adapter using the existing
self-hosted/NEXUS_USERNAME/NEXUS_PASSWORD convention. Never deploy from CI.

Success: focused behavior tests, go test ./..., go test -race ./... and go vet ./...
pass. Document the real-server smoke procedure separately from executed checks.
