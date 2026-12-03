# LittleHorse queue adapter

A small HTTP adapter for KEDA's built-in `metrics-api` scaler:

```text
KEDA -> HTTP adapter -> official LittleHorse Go SDK -> LittleHorse
KEDA -> Kubernetes external metrics -> HPA -> worker Deployment/StatefulSet
```

One adapter configuration serves one LittleHorse tenant. Identically configured
replicas independently read the same upstream count; there is no shared state,
polling, application retry loop, cache, database or custom autoscaling controller.

## Compatibility and count semantics

The SDK is pinned to **LittleHorse v1.3.2**. The minimum released server and root
Go module exposing `CountTaskRun` with `task_def_name` and `TASK_SCHEDULED` is
**v1.2.0**; this project targets **server v1.3.2**. The module is
`github.com/littlehorse-enterprises/littlehorse`, with packages under `sdk-go/`.
Go **1.27.4** builds this project. The KEDA example uses **2.21** trigger syntax.

Verified against the official tagged source:

- [API schema](https://github.com/littlehorse-enterprises/littlehorse/blob/v1.3.2/schemas/littlehorse/service.proto#L1890-L1905):
  `CountTaskRunRequest{task_def_name, status}` returns `Count.value`, an **eventually
  consistent int64**, not a transactional snapshot of dispatchable queue entries.
- [Count request validation](https://github.com/littlehorse-enterprises/littlehorse/blob/v1.3.2/server/src/main/java/io/littlehorse/server/streams/lhinternalscan/count/CountTaskRunRequestModel.java):
  requires a nonempty TaskDef name and accepts only `TASK_SCHEDULED`.
- [Count lookup](https://github.com/littlehorse-enterprises/littlehorse/blob/v1.3.2/server/src/main/java/io/littlehorse/server/streams/BackendInternalComms.java#L561-L582):
  reads a tenant-scoped counted index. A missing index returns successful zero;
  **the count RPC does not verify TaskDef existence**. The adapter checks each
  TaskDef with `GetTaskDef` at startup, then probes the count API. A TaskDef deleted
  afterward can still yield successful zero until the adapter restarts.
- [TaskRun indexing and retries](https://github.com/littlehorse-enterprises/littlehorse/blob/v1.3.2/server/src/main/java/io/littlehorse/common/model/getable/core/taskrun/TaskRunModel.java):
  the counted tag selects the backing TaskRun `status == TASK_SCHEDULED` and exact
  TaskDef. Initial scheduled work is included; running and terminal work is
  excluded. Historical attempts are not separate items. Retry backoff uses
  `TASK_PENDING`; future scheduled workflows and task nodes not yet reached do not
  contribute. **v1.3.2 still has a source-level retry-indexing limitation:**
  dispatching a retry sets the attempt status without transitioning the backing
  TaskRun status used by the counted index. Requeued attempts can be omitted even
  when their public TaskRun status is `TASK_SCHEDULED`. Do not rely on this count
  to measure a complete retry backlog. This path is effectively unchanged from
  v1.2.0.
- [RPC authorization defaults](https://github.com/littlehorse-enterprises/littlehorse/blob/v1.3.2/server/src/main/java/io/littlehorse/server/auth/RequestAuthorizer.java#L98-L149):
  [`countTaskRun` has no `@Authorize` override](https://github.com/littlehorse-enterprises/littlehorse/blob/v1.3.2/server/src/main/java/io/littlehorse/server/LHServerListener.java#L1357-L1364),
  so it defaults to **`ALL_ACTIONS` over `ACL_ALL_RESOURCES`** in the applicable
  authorization context (or an admin principal). Ordinary TaskRun read permissions
  are insufficient. Inadequate permissions return `PERMISSION_DENIED`. Account
  for this broad upstream privilege when provisioning the adapter identity.

These are source-verified findings, **not results from a live server test**. The
adapter returns the API's result unchanged; it cannot establish index freshness
or repair server counting defects. Verify counts on your cluster, particularly
after upgrading a server containing existing work. No fallback scans or derived
execution counters are used. An unavailable/incompatible API fails initialization
or returns a non-2xx response; it never becomes an empty queue.

## Configuration and running

Use [`examples/config.yaml`](examples/config.yaml). Queue aliases map to exact
TaskDef names; all configured TaskDefs must already exist in the selected tenant.
Names are case-sensitive alphanumeric/hyphen strings with alphanumeric ends.
Duplicate aliases or keys, null values, unknown fields, missing queues and
invalid settings fail startup. If you already have a JSON config, pass its path
with `-config`. Optional settings:

| Setting | Default | Accepted values |
|---|---|---|
| `rpcTimeout` | `"2s"` | Positive Go duration, at most `30s` |
| `maxConcurrentRequests` | `8` | Integer from `1` to `1024`, per replica |

Connection/authentication uses the official SDK's environment conventions:

| Environment variable | Use |
|---|---|
| `LHC_API_HOST` | **Required** hostname/IP, no scheme, credentials or port; bracket IPv6 |
| `LHC_API_PORT` | **Required** integer, `1`–`65535` |
| `LHC_TENANT_ID` | **Required** explicit tenant; no implicit default tenant |
| `LHC_API_PROTOCOL` | `PLAINTEXT` (SDK default) or `TLS` |
| `LHC_CA_CERT` | Optional PEM CA file for LittleHorse TLS; otherwise system roots |
| `LHC_CLIENT_CERT`, `LHC_CLIENT_KEY` | PEM client certificate/key files, supplied together for mTLS |
| `LHC_OAUTH_CLIENT_ID`, `LHC_OAUTH_CLIENT_SECRET`, `LHC_OAUTH_ACCESS_TOKEN_URL` | Supply all three for OAuth client credentials; token URL must be HTTPS |
| `LHC_GRPC_KEEPALIVE_TIME_MS`, `LHC_GRPC_KEEPALIVE_TIMEOUT_MS` | Optional positive millisecond durations; SDK defaults `45000` / `5000` |
| `LHC_GRPC_RESOURCE_EXHAUSTED_RETRY` | Unset or `false`; the SDK quota-retry interceptor is disabled |

TLS settings and OAuth require `LHC_API_PROTOCOL=TLS`; partial authentication
configurations are rejected rather than silently ignored. TLS files are validated
before SDK construction. This headless service supports TLS/mTLS and OAuth client
credentials, not interactive login/credential-file flows: `LHC_OAUTH_SERVER_URL`
and `LHC_OAUTH_CREDENTIALS_LOCATION` must be unset. The SDK installs its own tenant
and authentication metadata; the adapter creates no custom headers.
`HOME` must be set because the SDK evaluates a default credentials path even when
interactive authentication is disabled; the container sets it to `/home/nonroot`.

The SDK's client-credentials token source uses `context.TODO()` internally. The
process bounds `http.DefaultClient` with the configured RPC timeout before SDK
creation. Each RPC boundary also returns on deadline/cancellation, even if SDK
credential acquisition is still blocked. Outstanding SDK calls retain their
concurrency slots until they actually finish, preventing unbounded goroutines or
refresh waiters; subsequent requests may receive 503 in the meantime. Token
refresh can outlive an HTTP request because the SDK serializes refresh and may
probe more than one OAuth authentication style. Each token HTTP attempt is
bounded. Token endpoint TLS uses system roots, not `LHC_CA_CERT`.

For a trusted local plaintext development server, register the sample TaskDefs
first. If you only registered `resize-image`, point `-config` at a one-queue file
that maps `image-resizes` to it instead.
Run `curl` in a separate terminal after the adapter starts:

```sh
export LHC_API_HOST=localhost LHC_API_PORT=2023 LHC_TENANT_ID=default
go run . -config examples/config.yaml -listen :8080
curl --fail http://localhost:8080/queues/image-resizes
# {"queueDepth":40}
```

Keep credentials outside Git: inject OAuth secrets from a secret manager or
Kubernetes `secretKeyRef`; mount TLS files from externally provisioned Secrets.
The Kubernetes example uses mTLS. For OAuth instead, remove the client-cert/key
variables, retain TLS, and inject the three OAuth variables. Restart the adapter
after changing configuration or rotating credentials; it has no reload machinery.

## HTTP and failure handling

| GET path | Behavior |
|---|---|
| `/queues/{alias}` | `200 {"queueDepth":<nonnegative integer>}` after one successful count RPC |
| `/healthz` | Process liveness, no upstream call |
| `/readyz` | Successful initialization/configuration, no upstream call |

All responses have `Cache-Control: no-store`. An unconfigured alias returns `404`;
callers cannot choose a TaskDef, tenant or endpoint (query parameters do not
override configuration). Saturation, cancellation, unavailable upstream and quota
failures return `503`; RPC timeouts return `504`; other upstream/permission/API
failures and invalid/nil/negative responses return `502`. Zero is returned only
after a successful count response containing zero. HTTP errors contain no raw
upstream details. There is no stale-value fallback.

Startup performs serial, deadline-bounded `GetTaskDef` and `CountTaskRun` checks per
alias. Failure exits nonzero; the HTTP listener opens only after initialization.
Once initialized, LittleHorse outages affect queue requests, not health/readiness.
On SIGTERM/SIGINT, readiness clears, HTTP acceptance stops, active requests drain
for at most `rpcTimeout + 5s`, then the SDK connection closes. HTTP header/read/idle
timeouts are `5s` / `10s` / `60s`; write timeout is `rpcTimeout + 1s`.

Logs are JSON `log/slog`: startup, shutdown, invalid configuration and safe upstream
failure classifications. Successful requests are quiet. Credentials, auth headers,
connection strings, task inputs and workflow payloads are never logged. No
Prometheus endpoint or SigNoz dependency is required. If telemetry becomes useful,
prefer OpenTelemetry over OTLP.

## Kubernetes and KEDA

[`examples/kubernetes.yaml`](examples/kubernetes.yaml) contains the adapter's
Deployment, ClusterIP Service, non-secret ConfigMap, external TLS Secret reference,
resource sizing/probes and a ScaledObject targeting an **existing** StatefulSet
named `image-resize-workers`. The namespaces and TLS certificate names must match
your installation. Pin the GHCR image to a published release tag or digest before
deploying. The published image is `linux/amd64` only; the example Deployment
selects Linux nodes with that architecture. For a private image, provision a
Kubernetes image-pull Secret with GHCR read access and reference it in the
adapter pod spec.

The **ScaledObject and KEDA-generated HPA live in `task-workers`**, alongside the
worker StatefulSet; the adapter is in `autoscaling-adapters`, LittleHorse in
`littlehorse`, and KEDA can be in `keda`. Cross-namespace Service DNS is explicit.

- The example uses `format: json`, `valueLocation: queueDepth`,
  `metricType: AverageValue`, and **five queued tasks per pod**: a count of 40
  suggests eight replicas, subject to HPA tolerance, limits and stabilization.
- Minimum one / maximum twenty replicas, 300s downscale stabilization, one-pod-per-
  minute downscale limit, adapter sizing and probes are **starting values**.
- The `2s` RPC timeout is below KEDA's per-trigger `3s` HTTP timeout. Preserve
  response/network headroom when tuning. Increase Kubernetes termination grace
  beyond the drain deadline if you raise the adapter timeout.
- Scaling targets a Deployment or StatefulSet, **not a TaskDef**. Choose one target
  per worker pool. Multiple queue triggers choose the **largest** replica
  recommendation; they do not sum recommendations.
- Workers in different namespaces polling the same tenant and TaskDef share a
  queue. Do not aggregate responses from identical adapter replicas; they are
  copies of the same metric, not sharded demand.
- Queue-only scaling needs **safe worker draining**: work leaves the scheduled
  count as workers claim it, before execution completes. Workers must stop polling
  on termination and finish or safely recover in-flight tasks. Adapter draining
  does not implement worker draining.
- Let KEDA manage the HPA. Remove competing HPAs, and configure Helm/GitOps/other
  deployment tooling not to continually reset the worker's replica count.

The HTTP API is an unauthenticated internal endpoint; keep it ClusterIP-only and
restrict network access. [`examples/network-policy.yaml`](examples/network-policy.yaml)
allows KEDA's namespace to reach TCP/8080 and the adapter to reach selected
LittleHorse pods on TCP/2023 and cluster DNS on UDP/TCP 53. Adapt pod labels, ports
and namespace selectors. Node-local DNS needs its own appropriate egress rule.
If KEDA egress or LittleHorse ingress is separately restricted, add reciprocal
rules there. OAuth also needs TCP/443 egress to its token service; allow the actual
provider's destinations with your CNI's supported policy mechanism. A ClusterIP
alone is not an authorization boundary.

Queue aggregation, weighted demand and scale-to-zero are outside this version.

## Build, test and publish

```sh
go test ./...
go test -race ./...
go vet ./...
docker buildx build --platform linux/amd64 --load -t littlehorse-queue-adapter .
```

The multi-stage Dockerfile builds a static binary and runs as UID/GID 65532 in
distroless with CA roots. The Docker context excludes configuration and secrets.

GitHub-hosted runners run Go checks. PRs build the `linux/amd64` container without
pushing. Pushes to any branch in `scarcemedia/littlehorse-queue-adapter` build and
publish that image to `ghcr.io/scarcemedia/littlehorse-queue-adapter` after CI passes.
The tag includes the branch and short commit SHA, e.g. `branch-feature-queue_a1b2c3d`.
Each successful PR merge into `main` also gets a `YYYY.MM.NN` image tag and a
matching GitHub release. Direct pushes to `main` get only the branch tag.
`latest` moves after the release is created and never rolls back to an older
merge when runs finish out of order. There is no deployment job.

Maintainers should protect `main` before the first GHCR release: require PRs and the
`Go and container checks` status check before merging. After the first successful
publish, confirm the tags and GitHub release. GHCR packages start private, and
package visibility is managed separately from repository visibility. To allow
anonymous pulls, set the package to public in its **Package settings** and
verify an unauthenticated pull of the dated tag. If the workflow cannot write an
existing package, check **Manage Actions access** in the package settings and
grant the publishing repository write access.

## Real-server integration smoke check — not executed here

Use a disposable tenant on **LittleHorse 1.3.2** and a matching `lhctl` 1.3.2.
Both are available as `1.3.2` images in `ghcr.io/littlehorse-enterprises/littlehorse`
(`lh-server` and `lhctl`).
Configure the adapter and CLI for the same endpoint, tenant and authorized identity.
Pre-register `resize-image` and a no-input WfSpec whose single task uses it.
Use a one-queue adapter config if the other example TaskDefs are absent.

1. Stop all workers polling that tenant/TaskDef. Start the adapter. Confirm
   `/healthz` and `/readyz` return 200. Check a newly empty queue returns zero.
2. Create twenty workflow runs using your registered smoke WfSpec:

   ```bash
   export SMOKE_WFSPEC=your-registered-smoke-workflow
   for ((i=0; i<20; i++)); do lhctl run "$SMOKE_WFSPEC"; done
   lhctl count taskRun resize-image --status TASK_SCHEDULED
   curl --fail http://localhost:8080/queues/image-resizes
   ```

   Allow for index propagation; with one task per run and no other traffic, both
   should settle at 20. No worker should be able to consume the queued tasks yet.
3. Start the existing workers through your normal worker tooling. Repeat the CLI
   count and HTTP GET while tasks are claimed. Both should drain toward zero;
   independently confirm workflow completion (a drained queue alone is insufficient).
4. Separately exercise an immediate retry and a delayed retry. Inspect their
   TaskRun/attempt statuses and compare the count to confirm the documented server
   retry limitation on your exact build.
5. Verify an unconfigured alias returns 404. Configure a nonexistent TaskDef and
   confirm startup fails. Run with an insufficiently authorized identity and
   confirm initialization fails with a sanitized permission classification.
   After successful startup, interrupt upstream connectivity: queue GETs must
   fail non-2xx, never return zero, while local health probes remain successful.

Passed locally: Go tests (including in-process gRPC SDK integration), race tests,
vet and the no-push `linux/amd64` Docker build check. The live LittleHorse/KEDA
smoke check above has **not** been run.
