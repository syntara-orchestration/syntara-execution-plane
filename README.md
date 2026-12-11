# Syntara Execution Plane

The Execution Plane (EP) accepts and runs work dispatched by Syntara. This repository owns the standalone HTTP API, worker package, cluster and execution-target registries, work-item persistence, migrations for the `execution_plane` PostgreSQL schema, and the service container image.

Syntara owns user authorization, workflow dispatch, integrations, and the user interface. EP owns accepted work, execution state, and completion-event delivery. Temporal task tokens stay in Syntara and are not part of the EP API or schema. AO and EP may share a PostgreSQL server, but EP requires a distinct database and runtime role.

EP is one of several Syntara repositories. [Syntara](https://github.com/syntara-orchestration/syntara) is the orchestrator that accepts user intent and dispatches work; it submits that work to the EP API. The [Syntara Plugin SDK](https://github.com/syntara-orchestration/syntara-plugin-sdk) is a direct dependency: it provides the package the container entrypoint runs and the protobuf contract EP speaks to each node over gRPC, so it is shared by both the container images and the wire protocol. [Syntara Step Types](https://github.com/syntara-orchestration/syntara-step-types) defines the step and payload types a workload acts on; because EP routes and runs work through the gRPC contract and stays largely agnostic to the data being passed, it is only a potential dependency and may never become a required one.

## Requirements

- Python 3.12, 3.13, or 3.14
- [`uv`](https://docs.astral.sh/uv/)
- PostgreSQL for the service, plus a Kubernetes/OpenShift target for isolated script workloads

## Development

```bash
uv sync --locked --all-groups
uv run pytest
uv run ruff check src tests
uv run ruff format --check src tests
uv run mypy --strict src
```

`make test-coverage` runs unit tests and measures both `execution_plane` and
`execution_plane_client`, including branch coverage. It prints a coverage summary
and writes `coverage.xml`, `.coverage`, and `pytest-results.xml`. Override
`TEST_ARGS` to select another suite, for example
`make test-coverage TEST_ARGS='tests/client -v'`.

CI collects reports from the unit, PostgreSQL, and Kubernetes test jobs, then runs
`make coverage-combine` to merge the raw coverage data and JUnit results. The
`ep-coverage-combined` artifact contains the combined XML reports and an HTML
coverage report. To combine downloaded reports locally, extract each test job's
artifact into its own directory under `coverage-artifacts/` and run the same
target.

For a separate local EP database, copy `.env.example` to `.env` if you need to
override defaults. Generate local secrets and TLS material first (`make setup`,
or `./tools/generate_secrets.sh` and `uv run python -m tools.generate_certs`).
If a sibling Syntara checkout already has `backend/.secrets/jwt-primary.pub`,
the secrets script copies it so EP can verify tokens issued by local AO.
The standalone compose setup creates a local PostgreSQL server, an EP-owned
database, and separate migration/runtime roles.
Local work execution still requires a reachable Kubernetes/OpenShift target and
an image tag available to that cluster; there is no in-process script fallback.

Run the API directly with the EP database URL and AO's public service-token verification key:

```bash
EP_DATABASE_URL=postgresql+asyncpg://user:password@localhost/execution_plane \
EP_CREDENTIAL_ENCRYPTION_KEY=<base64url-encoded-32-byte-key> \
EP_AO_JWT_PUBLIC_KEY_PATH=/run/secrets/ao-jwt-public.pem \
EP_AO_JWT_ISSUER=https://syntara.example.com \
EP_API_TLS_CERT_PATH=/run/secrets/ep-api/tls.crt \
EP_API_TLS_KEY_PATH=/run/secrets/ep-api/tls.key \
EP_API_TLS_CLIENT_CA_PATH=/run/secrets/ep-api/ca.pem \
uv run execution-plane-api
```

Application logging is structured by default; see [OTEL logging](docs/otel-logging.md) for collector, authentication, and resource settings.

The API exposes versioned OpenAPI at `/docs`, authenticated work submission, scoped status reads and cancellation under `/v1`, plus liveness and readiness endpoints. Work moves through `pending`, `claimed`, `dispatched`, and `running`; cancellation persists `cancellation_requested=true` without changing the execution status, and work only becomes `cancelled` after cancellation is confirmed. `reconciliation_required` makes an uncertain external outcome visible instead of launching a duplicate. Cancellation identifies an existing work item by UUID; an unknown UUID returns HTTP 404. Configure EP-owned HTTPS with `EP_API_PORT`, `EP_API_TLS_CERT_PATH`, and `EP_API_TLS_KEY_PATH`; `EP_API_TLS_CLIENT_CA_PATH` makes the API validate client certificates when provided. SIGINT and SIGTERM trigger clean shutdown, with API in-flight requests bounded by `EP_API_GRACEFUL_SHUTDOWN_SECONDS` (default 20). Kubernetes manifests expect a TLS certificate in `execution-plane-api-tls` whose SAN matches the service DNS name. The API requires signed AO service tokens with `exp`, `iat`, `iss`, `aud`, and `client_id` claims, plus the operation's required scope in `scope`.

Each API or worker process owns one shared PostgreSQL connection pool. Stores
borrow connections for individual database operations and return them before
waiting on workloads. Configure the pool through these environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `EP_DB_POOL_SIZE` | `5` | Maximum retained connections; must be at least 1. |
| `EP_DB_POOL_MAX_OVERFLOW` | `0` | Additional temporary connections allowed during bursts; must be nonnegative. |
| `EP_DB_POOL_TIMEOUT` | `30` | Seconds to wait for a pool connection before raising an error; must be finite and positive. |

With the defaults, an API process uses at most five database connections, and a
worker uses at most six, including its separate, dedicated LISTEN connection.
Pools open connections on demand and check their health before reuse. Budget
connections across all processes and replicas, including rolling-update overlap.
The acquisition timeout does not limit WorkItem runtime. Overflow connections,
when enabled, are closed on return rather than retained for reuse.

Run the worker with the same EP database and a fixed AO completion callback URL:

```bash
EP_DATABASE_URL=postgresql+asyncpg://user:password@localhost/execution_plane \
EP_CREDENTIAL_ENCRYPTION_KEY=<base64url-encoded-32-byte-key> \
EP_COMPLETION_CALLBACK_URL=https://syntara.example.com/api/execution_plane/v1/commands \
EP_CREDENTIAL_RESOLUTION_CALLBACK_URL=https://syntara.example.com/api/execution_plane/v1/commands \
EP_CALLBACK_CA_CERT_PATH=/run/secrets/completion-ca.pem \
EP_CALLBACK_CERT_PATH=/run/secrets/execution-plane-completion.crt \
EP_CALLBACK_KEY_PATH=/run/secrets/execution-plane-completion.key \
EP_CREDENTIAL_RESOLUTION_CALLBACK_CA_CERT_PATH=/run/secrets/credential-resolution-ca.pem \
EP_CREDENTIAL_RESOLUTION_CALLBACK_CERT_PATH=/run/secrets/execution-plane-credential-resolution.crt \
EP_CREDENTIAL_RESOLUTION_CALLBACK_KEY_PATH=/run/secrets/execution-plane-credential-resolution.key \
uv run execution-plane-worker
```

Apply the EP migrations independently from Syntara's migration chain:

```bash
DATABASE_URL=postgresql+asyncpg://user:password@localhost/execution_plane \
uv run alembic -c alembic.ini upgrade head
```

Build the worker image from this repository root:

```bash
podman build -f Containerfile -t localhost/execution-plane:dev .
```

The independent local compose stack is started from this repository with
`make setup && uvx podman-compose up --build`. The worker submits each script as a
short-lived Kubernetes Job in the selected execution target. Configure
`EP_WORKLOAD_RUNNER_IMAGE` to an image available to that target cluster and grant
the resolved Cluster credential the permissions listed below in the target
namespace. `EP_WORKLOAD_ALLOWED_EGRESS_CIDRS`
is an operator-reviewed JSON list of destinations the workload may reach; without
it, workloads can resolve DNS but have no general egress. If a whole IP family is
allowed, also set `EP_WORKLOAD_FORBIDDEN_EGRESS_CIDRS` to the AO, Temporal,
Execution Plane, and database address ranges that must remain unreachable.
Per-integration Kubernetes API trust roots are stored encrypted in EP.

The target-cluster service account needs `create/get/delete` on Jobs, `list` on
Pods, `get` on `pods/portforward`, and `create/get/list/patch/delete` on
NetworkPolicies, `create/delete` on Secrets, plus cluster-scoped `get` on
Namespaces for the Resource Monitor and workload fsGroup selection. EP creates
an immutable, per-attempt TLS Secret containing only the workload server
certificate/key and client CA; the
Secret is owned by the Job and removed during cleanup. EP's client key remains
in worker memory. The target-cluster administrator is responsible for enabling
and verifying encryption at rest for Kubernetes Secret data in etcd; EP does not
configure or verify this cluster setting. Enabling Secret encryption at rest is
strongly recommended ([Kubernetes guidance](https://kubernetes.io/docs/tasks/administer-cluster/encrypt-data/)).
That Role is `deploy/kubernetes/execution-target/rbac.yaml`.
The workload TLS key is mounted with mode `0440`. Before creating the workload,
EP reads the target namespace's SCC group-allocation annotations. When it finds
them, EP leaves the pod `fsGroup` unset so the SCC can assign its allowed group.
Other Kubernetes targets use `65532` by default. Set
`EP_RUNTIME_TLS_FS_GROUP` to explicitly override that behavior globally, or set
`EP_RUNTIME_TLS_FS_GROUPS` to a JSON object mapping namespace names to GIDs for
per-namespace overrides. These settings can be supplied in the worker
environment or the `execution-plane-config` ConfigMap. Per-namespace overrides
are useful for custom SCCs that do not use the namespace-allocated group.
`EP_WORKLOAD_ALLOWED_EGRESS_CIDRS` is an operator-reviewed JSON list of
destinations the workload may reach; without it, workloads can resolve DNS but
have no general egress. If a whole IP family is allowed, also set
`EP_WORKLOAD_FORBIDDEN_EGRESS_CIDRS` to the AO, Temporal, Execution Plane, and
database address ranges that must remain unreachable. Validate enforcement with
the target cluster's CNI before enabling workloads. Per-integration Kubernetes
API trust roots and submitted invocation payloads are encrypted at rest by EP.

Local helper scripts under `tools/` cover the rest of a first bring-up. EP does
not issue tokens; `tools/generate_jwt_for_ep.py` signs an AO service JWT with the
local or sibling Syntara ES256 key.
`tools/deploy_kind_execution_target.py` creates a kind cluster, applies
`deploy/kubernetes/execution-target/rbac.yaml`, registers the Cluster, then
explicitly registers an ExecutionTarget with the chosen namespace. Re-running
the tool updates the existing target. `tools/submit_work_item.py` posts a script work item to the
local API.

When workload Pods run in a namespace separate from the dispatcher ServiceAccount,
pass both namespaces explicitly. For example, use `--namespace ao-execution
--dispatcher-namespace execution-plane` to bind the dispatcher only in the
workload namespace while keeping its ServiceAccount in `execution-plane`.

```bash
make setup
uvx podman-compose up --build -d

# Service token for curl.
uv run python -m tools.generate_jwt_for_ep

# Kind cluster + default ExecutionTarget (needs kind and kubectl)
uv run python -m tools.deploy_kind_execution_target

# Submit a script work item; --wait polls until it is terminal
uv run python -m tools.submit_work_item
uv run python -m tools.submit_work_item --language bash --code 'echo hello' --wait
```

Makefile aliases: `make generate-token`, `make kind-target`, and `make submit-work`.

When AO's `make dev` runs EP on the host, use
`make kind-target KIND_ARGS='--host-worker'` to register Kind's published host
endpoint. Set `KIND_EXPERIMENTAL_PROVIDER=podman` for Podman,
`EP_API_CA_FILE` to AO's `backend/.secrets/certs/ca.pem`, and
`EP_AO_JWT_ISSUER` to AO's configured public URL. Add `--recreate` to
`KIND_ARGS` when replacing the local Kind cluster.

The Kubernetes base manifests are in `deploy/kubernetes/base`; provide the
database URLs, AES key, AO JWT verification key, outbound mTLS material, server
TLS certificate, and AO completion-notification/credential-resolution/JWT issuer URLs as Kubernetes Secrets and a
ConfigMap before applying them. Target-cluster dispatcher RBAC is
`deploy/kubernetes/execution-target/rbac.yaml`. AO supplies the node image reference in the
request and must pin it by digest. EP applies a NetworkPolicy before creating the
Job; it denies ingress and permits only DNS plus configured egress CIDRs. Verify
that the target cluster's CNI enforces NetworkPolicy before enabling script
workloads.

The management image runs as UID 1001. Its default command starts the controller worker; use `execution-plane-api` for the HTTP service. EP does not connect to AO's database or Temporal. User code runs in a separate workload Pod with bounded CPU and memory, a read-only root filesystem, no service-account token, no Linux capabilities, gRPC-only application communication, and a per-attempt NetworkPolicy. A Kubernetes Job can start a container more than once; this implementation uses one completion, no Job retries, an attempt identity, a lease fence, and `reconciliation_required` after an uncertain Execute boundary. The existing node runtime cannot replay a result after EP crashes between receiving it and committing it. Target-cluster CNI enforcement, production RBAC, approved egress ranges, cancellation behavior, and live-cluster recovery still require deployment validation before production isolation can be claimed.

## Ownership

Use this repository for EP worker, registry, migration, and placement changes. Make coordinated API, authorization, integration, and workflow changes in [Syntara](https://github.com/syntara-orchestration/syntara), and link the changes across pull requests.

## Command API and shared contracts

All mutations use `POST /v1/commands`. Work, cluster-binding and execution-target
state is available through the resource query endpoints. Commands are not
persisted, and no command-status or child-history endpoint is provided. Work
completion is delivered as a `work.execute.completed` command.

The separately installable `src/execution_plane_client` package contains only
command contracts, validation, the handler registry and handler protocol. EP
owns the routes, handlers and existing domain persistence. See
[the integration contract](docs/integration.md) for payloads, permissions,
resource identities and outbound notification configuration.
