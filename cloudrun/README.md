# Cloud Run demo deployment

This directory deploys the **public demo** of inference-guard to Cloud Run:
one service, `inference-guard-gateway`, running the Go gateway with the demo
API, the sandbox key store and the built-in model server in the same
container. The React console is **not** containerized here — it runs
locally (Vite dev server or `npm run build`) and talks to the service over
its public URL.

It is intentionally separate from the Kubernetes stack in `../deploy/` and
`../infra/gcp/`:

- nothing here is applied to the cluster, nothing in the cluster reads
  anything here;
- the demo has its own terraform directory (`../infra/cloudrun/`), its own
  image repository (`inference-guard-demo` — `just down` purges the
  cluster stack's `inference-guard` repository and cannot touch this one),
  and its own deploy identities.

## Cost profile

| Resource | Free tier | Idle cost |
|---|---|---|
| Cloud Run service (1 vCPU / 512 Mi, min 0 / max 1 instances) | 2M requests, 180k vCPU-s, 360k GiB-s per month | **$0** (scale-to-zero) |
| Artifact Registry repo `inference-guard-demo` | first 0.5 GB free | ≈ $0.01–0.05 / month (one small Go image) |
| Cloud Build (only during deploys) | 2,500 build-minutes / day | $0 |
| WIF pool / provider / service accounts | free | $0 |

A deployed-but-idle demo bills **nothing**; a few minutes of demo traffic
cost cents. There is no GPU, no vLLM process, no cluster: the gateway runs
the simulated model server on a loopback port inside the same container
(see "Real model" below for switching it off).

Autoscaling is what Cloud Run does natively: requests wake the instance
(from zero), 80 concurrent requests share one instance, and after ~60 idle
seconds it scales back to zero. `max-instances 1` caps the bill; the per-key
sandbox store is in-memory, so the demo stays correct only while there is
one instance — do not raise `max-instances` without adding a shared store.

## The three moving parts

| Piece | Where | What |
|---|---|---|
| Bootstrap (one-time) | `../infra/cloudrun/` | terraform: image repository + GitHub Actions deploy identity (Workload Identity Federation, keyless) |
| Deploy (every push) | `../.github/workflows/cloudrun-demo.yml` | tests the Go module, builds the root Dockerfile, updates the Cloud Run service |
| Deploy (manual, no CI) | `cloudrun/deploy.sh` | the same build + deploy + smoke test, from a laptop |

`deploy.sh` exists for deploys without GitHub Actions — a cold deploy from
your machine, or a quick env-var change (`DEMO_KEYS`, `SANDBOX_PIN`,
`CORS_ORIGIN`). It uses gcloud + Cloud Build + Cloud Run only; it does not
touch GKE, kubectl or the cluster stack's terraform state.

## One-time setup

```bash
# 1. authenticate
gcloud auth login

# 2. configure — use the SAME project_id/region as your cluster stack's
#    terraform.tfvars (the demo lives beside it in one project)
cp infra/cloudrun/terraform.tfvars.example infra/cloudrun/terraform.tfvars
#    edit: project_id, region (github_owner/github_repo are prefilled)

# 3. review, then create the bootstrap
just cloudrun-plan
just cloudrun-up          # ~1 min: repository + deploy identity, cents/month

# 4. copy the printed outputs into GitHub repository secrets:
#      GCP_WIF_PROVIDER  -> output wif_provider
#      GCP_DEPLOY_SA     -> output deployer_email
#      GCP_PROJECT_ID    -> your project id
#      GCP_REGION        -> your region
#    optional secrets: DEMO_KEYS, SANDBOX_PIN, CORS_ORIGIN
```

No new GCP project is needed — Cloud Run, Artifact Registry and the
identities are resources inside your existing project, billed to the same
startup credits. Nothing about the cluster changes.

## Deploy and test in prod

Push to `main` touching `cmd/gateway/**`, `internal/**` or `cloudrun/**`:
the workflow runs `go vet` + `go test`, builds, deploys, and prints the
service URL. Or manually:

```bash
just cloudrun-deploy PROJECT_ID REGION
# ... ends with a smoke test: mint a key + GET /api/overview
```

Then exercise the full API surface against the prod URL:

```bash
URL=https://inference-guard-gateway-xxxx.run.app

TOKEN=$(curl -s -X POST "$URL/api/sandbox/session" | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')
curl -s -H "X-Sandbox-Key: $TOKEN" "$URL/api/overview"          # console snapshot
curl -s -X POST -H "X-Sandbox-Key: $TOKEN" \
  -d '{"action":"start","tenant":"tenant-a","concurrency":16}' "$URL/api/traffic"
curl -s -X POST -H "X-Sandbox-Key: $TOKEN" -d '{"action":"stop","tenant":"*"}' "$URL/api/traffic"
curl -sN -X POST "$URL/v1/chat/completions" \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer dev-key-a' -H "X-Sandbox-Key: $TOKEN" \
  -d '{"model":"inference-guard-mock-0.5b","messages":[{"role":"user","content":"hi"}],"stream":true}'
```

The React console connects to the same URL:

```bash
echo 'VITE_API_BASE_URL=https://inference-guard-gateway-xxxx.run.app' > .env.local
npm run dev
```

## Local run (no GCP, no Kubernetes, no Docker)

```bash
just demo-local     # gateway + demo API + sandbox + model server on :8080
```

or the raw form:

```bash
GATEWAY_ADDR=127.0.0.1:8080 \
GATEWAY_UPSTREAM=http://127.0.0.1:8001 \
GATEWAY_API_KEYS="dev-key-a=tenant-a,dev-key-b=tenant-b" \
GATEWAY_DEMO_ENABLED=true \
GATEWAY_MOCK_ENABLED=true \
go run ./cmd/gateway
```

Test the endpoints with the same curl recipe as above, with
`URL=http://localhost:8080`. `go test ./...` covers the packages.

## What is real, what is simulated

Everything the console shows is computed by the real gateway chain from real
requests: admission, per-tenant token buckets, concurrency slots, the AIMD
controller reacting to queue/KV-cache/TTFT signals, metering, SSE streaming
and the sandbox key store. The only simulated part is the model **weights**:
`internal/mockvllm` is an OpenAI-compatible HTTP server with vLLM-shaped
`/metrics`, running on loopback inside the container, that streams
deterministic completions and saturates at a configured concurrency so the
AIMD loop has something to react to within seconds. The UI labels it
("simulated model"); nobody is meant to believe a 0.5B model lives here.

To run against a **real** model server (your GKE vLLM service, or any
OpenAI-compatible endpoint), deploy the gateway with:

```bash
GATEWAY_UPSTREAM=https://your-vllm-endpoint
GATEWAY_VLLM_METRICS_URL=https://your-vllm-endpoint/metrics
GATEWAY_MOCK_ENABLED=false
```

and keep the demo keys separate from production credentials via
`GATEWAY_DEMO_KEYS`.

## Security posture of the public demo

There is no login screen by design:

- every demo API route except key minting requires a live sandbox key
  (`X-Sandbox-Key`), expiring after `GATEWAY_DEMO_SESSION_TTL` (default
  **30 minutes**) and wiped with the process — Cloud Run scales to zero, and
  every scale-to-zero wipes the whole key store;
- on demo deployments the `/v1/*` inference routes require **both** a valid
  tenant API key **and** a live sandbox key, so a public URL is not an open
  proxy;
- minting is throttled per origin (`GATEWAY_DEMO_MINT_PER_MINUTE`,
  default 10) and capped by `GATEWAY_DEMO_MAX_SESSIONS` (default 100);
- the demo API itself is rate-limited per session key (overview 120/min,
  traffic 30/min);
- optionally set `GATEWAY_DEMO_SANDBOX_PIN` to require a shared PIN before
  any key is minted;
- CORS defaults to `*` (safe: no cookies, the expiring keys are the access
  control) and can be pinned to your UI origin via `GATEWAY_DEMO_CORS_ORIGINS`.

## Teardown

```bash
just cloudrun-down PROJECT_ID REGION
# deletes the Cloud Run service, then destroys the bootstrap; prints the
# same cost check as `just down`
```

The cluster stack's `just down` is unaffected: it purges its own
`inference-guard` repository and destroys infra/gcp; the demo repository is
a different resource and only this recipe removes it.

## Environment reference (gateway demo mode)

| Variable | Default | Meaning |
|---|---|---|
| `GATEWAY_DEMO_ENABLED` | `false` | Mount `/api/*`, CORS, sandbox gate on `/v1/*` |
| `GATEWAY_DEMO_SESSION_TTL` | `30m` | Sandbox key lifetime; wiped with the process |
| `GATEWAY_DEMO_MAX_SESSIONS` | `100` | Live keys held at once |
| `GATEWAY_DEMO_MINT_PER_MINUTE` | `10` | Mints allowed per origin per minute |
| `GATEWAY_DEMO_CORS_ORIGINS` | `*` | Comma-separated origins, or `*` |
| `GATEWAY_DEMO_SANDBOX_PIN` | *(unset)* | Optional PIN for minting |
| `GATEWAY_DEMO_KEYS` | *(unset → all)* | Subset of `GATEWAY_API_KEYS` the console publishes |
| `GATEWAY_DEMO_TRAFFIC_MAX_CONCURRENCY` | `16` | Ceiling for the flood button |
| `GATEWAY_MOCK_ENABLED` | `false` | Start the built-in model server |
| `GATEWAY_MOCK_ADDR` | `127.0.0.1:8001` | Model server listen address |
| `GATEWAY_MOCK_TTFT` | `300ms` | Base time-to-first-token |
| `GATEWAY_MOCK_TOKEN_DELAY` | `35ms` | Pause between streamed chunks |
| `GATEWAY_MOCK_SATURATION_CONCURRENCY` | `8` | Requests the simulated "GPU" runs at once before queueing |

All defaults keep the Kubernetes deployment byte-for-byte identical: demo
and mock are off unless the env vars say otherwise.
