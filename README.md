<h1 align="center">InferShift</h1>
<p align="center"><strong>Plan how much LLM inference traffic each site can take when another site fails.</strong></p>
<p align="center">
  <a href="deploy/control/Chart.yaml"><img src="https://img.shields.io/badge/release-v1.0.0--rc.8-007ec6?style=flat" alt="release v1.0.0-rc.8"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-007ec6?style=flat" alt="license Apache-2.0"></a>
  <a href="go.mod"><img src="https://img.shields.io/badge/Go-1.25-00add8?style=flat" alt="Go 1.25"></a>
  <a href="#run-locally"><img src="https://img.shields.io/badge/Python-3.11%2B-3776ab?style=flat" alt="Python 3.11+"></a>
  <a href="web/package.json"><img src="https://img.shields.io/badge/Node.js-22.12%2B-5fa04e?style=flat" alt="Node.js 22.12+"></a><br>
  <a href="deploy/observer/observer.py"><img src="https://img.shields.io/badge/observer-read--only-00897b?style=flat" alt="observer read-only"></a>
  <a href="#connect-real-clusters"><img src="https://img.shields.io/badge/metrics-Prometheus-e6522c?style=flat" alt="metrics Prometheus"></a>
  <a href="internal/store/etcd.go"><img src="https://img.shields.io/badge/storage-etcd-7656be?style=flat" alt="storage etcd"></a>
  <a href="deploy"><img src="https://img.shields.io/badge/deploy-Kubernetes-326ce5?style=flat" alt="deploy Kubernetes"></a>
</p>
<p align="center"><strong>English</strong> · <a href="docs/README.zh-CN.md">简体中文</a></p>
<p align="center"><a href="#run-locally">Quick start</a> · <a href="#explore-the-console">Console</a> · <a href="#how-failover-works">Failover</a> · <a href="#verification">Tests</a> · <a href="contracts/openapi.yaml">API</a></p>

A site handling **100 requests per second** goes offline. Moving all 100 to the remaining sites could overload them. A conversation that lost its KV cache needs fresh prefill work, and retries compete for the same network capacity as new requests.

InferShift uses observed capacity, cache reuse, retries and shared limits to propose a traffic split. In the bundled replay it assigns **29 requests/s to B, 40 to C and leaves 31 unassigned**. You can inspect the bottlenecks and the evidence behind that decision before authorizing any traffic.

**Release candidate 1.0.0-rc.8** · The examples below run without a GPU, model weights or cluster credentials. The console uses synthetic telemetry. Production GPU throughput and failover times still require on-site validation.

![Inspecting Shanghai, running a Replay assessment for idc-a and exporting the decision evidence](docs/assets/console-walkthrough-en.gif)

*15-second walkthrough · [View the 100 RPS decision as a PNG](docs/assets/console-replay-en.png)*

## Run locally

Run the commands from the repository root. Choose the path that matches what you want to inspect.

| Goal | Requirements | Command |
|---|---|---|
| Reproduce the traffic split | Go 1.25 and Make | `make replay` |
| Check a capacity estimate | Python 3.11+, standard library | `python3 tools/screen.py examples/cold.json` |
| Explore the interactive console | Go 1.25, Make, Node.js 22.12+ and npm | `make lab` |

### Read the replay

```sh
make replay
```

The [evaluation](examples/control/evaluation.json) takes `idc-a` offline for a 300-second planning horizon. The [input bundle](examples/control/bundle.json) fixes the resource snapshot, policy and calibration. Look for `Decision.verdict = CANDIDATE` and inspect `Decision.steps[0]`.

| Pool | Additional logical requests/s | Reserved retries/s | Binding constraint |
|---|---:|---:|---|
| `chat-b` | 29 | 8 | Prefill capacity |
| `chat-c` | 40 | 10 | Shared link |

The 18 retry attempts per second are already budgeted. Adding them to the 69 logical requests would double-count work. The remaining demand appears as `unassignedRps: 31`. Replay issues no grants.

**Why does the Python screen return 70?** The [screen](examples/screen-result.json) applies a fractional retry multiplier. The planner reserves whole retry attempts at each destination. That rounding costs one logical request/s in this example. The screen always returns `executable: false`.

## Explore the console

```sh
make lab
```

Open [127.0.0.1:4180](http://127.0.0.1:4180). The console follows your browser language. Select **English** or **简体中文** in the top bar or on the sign-in page to switch. Your browser remembers the choice. The lab runs on loopback with eight synthetic sites and in-memory state. Stop it with **Ctrl+C**. Restarting resets the data.

### 1. Find the shared link

In [Overview](http://127.0.0.1:4180/#overview), select **Shanghai** to inspect its workload. Close the panel, choose **Open topology** and select `backbone` under **Physical dependencies**. The table shows why the planner has to budget bandwidth across both `chat-b` and `chat-c`.

![Eight synthetic sites, resource use and active alerts in the local console](docs/assets/console-overview-en.png)

<details>
<summary>See the topology and shared resources for both pools</summary>

![The resource table lists backbone as a shared dependency of chat-b and chat-c](docs/assets/console-topology-en.png)

</details>

### 2. Compare warm and cold caches

In [Simulation](http://127.0.0.1:4180/#simulation), select **Run simulation** with the default settings. Hover over the chart and switch between completions, queued requests and requests in flight. The shaded interval marks the outage.

![Running the simulation, inspecting the outage interval, switching chart metrics and exporting JSON](docs/assets/console-simulation-en.gif)

<details>
<summary>See the complete simulation report for 3,600 synthetic requests</summary>

Both scenarios delivered 3,114 requests. With prefix reuse, 1,685 met the latency target, compared with 1,473 on the cold path. The difference is 212 requests in this run.

![Simulation report comparing prefix reuse and cold-cache performance with seed 42](docs/assets/console-simulation-en.png)

</details>

To try a smaller workload, import the [sample arrivals](examples/control/arrivals.json) and rerun the simulation. The trace contains seven requests, including one cancellation.

### 3. Reproduce the traffic split

In [Plans & approvals](http://127.0.0.1:4180/#plans), select **New assessment**. Choose Replay, select only `idc-a` as the failed domain and keep the 300-second horizon. Submit, open the result and select **Export evidence** to download the evidence.

<details>
<summary>Check the allocation and retry reservations against the CLI replay</summary>

![Replay decision for 100 requests per second with 29 allocated to chat-b, 40 to chat-c and 31 unassigned](docs/assets/console-replay-en.png)

</details>

## How failover works

| Stage | What the system does | Where to look |
|---|---|---|
| Observe | Collect site measurements and check freshness and agreement. | [Observer](deploy/observer) · [Fleet reader](tools/fleet.py) |
| Plan | Estimate prefill, decode, KV memory and link demand across shared resources. | [Planner](internal/planner) · [Decision schema](contracts/decision.schema.json) |
| Authorize | After approval, reserve the group in etcd. Issue a signed permit only after all installations and leases are read back. | [Control plane](internal/control) · [Signer](internal/issuance) |
| Enforce | Check the permit and local limits at each gateway. A request does not wait for the central planner. | [Regional contract](contracts/region.yaml) · [Router](deploy/router) |
| Reconcile | Check delivery and latency before increasing traffic. Hold reservations while a write is uncertain and release them after confirmed drain. | [Observation schema](contracts/observation.schema.json) · [Recovery](tools/recovery.py) |

A `CANDIDATE` is a proposal. `UNKNOWN` means the evidence is insufficient. `BLOCKED` means the constraints rule out additional traffic. Only a separately approved Guarded plan can enter the delivery workflow. The [default chart](deploy/control/values.yaml) starts the API and planner with `Guarded: false`.

For a small example of why timeouts matter, run `python3 tools/check_transfer.py`. The [counterexample](examples/transfer-result.json) shows how releasing a reservation after a lost acknowledgement can expose 140 units against a budget of 100.

### Planning and site integrations

The [recovery replay](examples/control/planning.md) starts at 20 RPS and forecasts 41 and 69 RPS at 90 and 180 seconds. It explains how to select capacity, cost or first-token latency, review deferred traffic, and request a one-time hold on a critical alarm. Every traffic increase needs a new approval.

| Task | Local guide |
|---|---|
| Check runtime and model files before registration | [OCI and model digests](examples/site/artifact.md) |
| Verify generation readiness, fail over before admission and reconcile uncertain requests | [Dual-node runbook](examples/site/readiness.md) |
| Validate device telemetry and measured capacity | [DCGM and MIG](examples/site/dcgm.md) · [Calibration and holdout checks](examples/site/profiles.md) |
| Compare prefix reuse, transfer and recomputation | [Offline KV replay](examples/site/cache.md) |
| Configure login and alerts, preview signed invoices or review an upgrade | [Operations guide](examples/platform/operations.md) |

## Verification

For the local suite, use Go with race detection support, Python 3.11+ and OpenSSL 3. Install Helm for chart checks. The [CI workflow](.github/workflows/verify.yml) also runs Chromium, etcd and container builds.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-test.txt
make check PYTHON=.venv/bin/python
```

For integration tests, put etcd 3.6 and the matching `etcdutl` on your PATH. Run the scale and stress tests separately on a machine with spare capacity.

```sh
export ETCD_BIN="$(command -v etcd)"
make integration PYTHON=.venv/bin/python
make fault-matrix PYTHON=.venv/bin/python
make atomic-scale
INFERSHIFT_ROLL_RENEWAL=1 make renewal-stress
```

The [local fault matrix](tools/fault_matrix.py) reports F01–F18 individually and fails on missing, skipped or failed cases. It uses CPU fixtures and loopback services. Field acceptance is separate.

The [scale test](internal/compute/atomic_scale_test.go) uses two local etcd instances, mTLS and synthetic capacity for 2,000 pools. Its largest group has 4,096 routes across 16 ingress points. With the flag above, the stress test rotates four gateways at a time and checks that renewals finish within 3.5 seconds, before the previous permit expires. The lease lasts 8 seconds.

<details>
<summary>Run and verify a 24-hour local soak</summary>

Use a fresh directory, keep the host awake and leave at least 2 GiB free. The test runs in the foreground.

```sh
make build soak-probe
run_dir="$(mktemp -d)"
echo "$run_dir"
.venv/bin/python -B tests/soak_local.py --etcd "$(command -v etcd)" \
  --probe "$PWD/tests/soak_probe.sh" --renewal --status "$run_dir/status.json" \
  > "$run_dir/result.log"
.venv/bin/python tools/verify_soak.py --require-blob-gc --require-renewal --require-follow --require-resources "$run_dir"
```

The probe creates a fresh 4,096-route group every five minutes and checks three renewals. A full pass requires exit code 0 and `dayPassed: true`. This measures the control plane over a day. Each group is short-lived.

Each probe also checks delivery during an outage, after renewal and after recovery with CPU fixtures. The resource check requires at least 90% of samples per complete hour for both API and planner. It flags three increasing hourly minima spanning at least 32 MiB of heap growth or 64 additional goroutines. Investigate flagged trends before accepting a run.

</details>

## Connect real clusters

See [managed failover and recovery](examples/site/readiness.md), [vLLM lifecycle evidence](examples/site/lifecycle.md) and [continuous capacity validation](examples/site/profiles.md). Calibration results stay advisory.

Start with read-only observation. The [sample site](examples/fleet/b.json) contains reserved addresses. This command renders Kubernetes objects locally without applying them.

```sh
python3 -B deploy/observer/render.py examples/fleet/b.json
```

For an actual installation, use a private copy of each [site configuration](examples/fleet). Check the Prometheus endpoint, CA, read-only token, metric labels and expected targets. The reference deployment uses three scheduling zones and a pre-created `prom-reader` Secret. Two observers per site must agree on the same fresh window. The fleet reader returns `UNKNOWN` and exit code 2 if evidence is missing.

Calibrate spare capacity on the target hardware. Observed throughput alone cannot establish headroom. Record latency, failure cases and rollback conditions in the [field checklist](examples/field-report.md) before enabling writes.

## Project map

- [Control API](contracts/openapi.yaml) · [Organizations and drills](contracts/operations.yaml) · [Upstream routing](contracts/upstream.yaml)
- [GPU inventory and model deployment](deploy/agent) · [Compute contract](contracts/compute.yaml) · [Site collection](deploy/site) · [Client SDK](sdk)
- [Simulation and cost analysis](contracts/insights.yaml) · [Export examples](examples/site/exports.json) · [Third-party notices](docs/THIRD_PARTY_NOTICES.txt)
