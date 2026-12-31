# Module 06 Phase 2A.13B hosted execution readiness

**Decision: hold hosted execution.** The checkout has an offline-tested isolation guard and compatible local artifact bytes. The artifact issuer, protected workflow and live isolation controls still need approval. All real-service verdicts remain INCOMPLETE.

## Workspace and artifacts

Branch `codex/module06-training-inference-acceptance` at `33d77ba3a6509749bb3f3a478ddd56b59b17838c`. Initial inventory had 15 tracked modifications and 45 untracked paths. Phase 2A.13A lifespan, consumer and test changes are present. The separate main checkout still reported its existing modified .gitignore and was 131 commits behind the local upstream reference. Only the two documentation files in this worktree are changed by this audit.

| Source | Required identity and retrieval | Decision |
|---|---|---|
| Operator-provided immutable bundle | Named authorized model/artifact custodian supplies an immutable bundle ID and independently approved digest manifest. Use a protected environment and short-lived read-only delivery. | Preferred if issuer and delivery can be approved. No approved bundle ID currently established. |
| Existing owner-controlled storage | Verify owner, immutable object/version IDs, manifest digest and read-only retrieval restricted to the approved job identity. Test expiry and revocation. | Conditional. No eligible storage identity or access grant verified. |
| Existing approved project artifact | Require repository, workflow reference, producer commit, run/attempt and immutable artifact ID with independently verified provenance. Review visibility and retention. | Conditional. No approved hosted project artifact located in the reviewed repository configuration. |

Local read-only validation used the two raw checkpoint copies under ml/saved and ml/saved_v1_pre_leakage_fix with ml/saved_v2_a1/scalers. Both passed the existing [guard](../tests/module06_compose_guard.py). The manifest byte SHA-256 was `4bcd2fe2c5425f679da3ff554bfc025c0d7cdc3d78e6d80adec3c9cde821aa70`. The raw checkpoint SHA-256 is `d1d0d1a329ecb9b2efffcdb7503cba076df4f68ac0d644a4f56a30d4f88948d0`. The guard's SCALERS and STATISTICS maps enumerate all eight remaining expected digests. The manifest binds the raw-24-v1 contract, feature order, four datasets and 30-cycle window. The statistics guard accepts reviewed newline variants. Future delivery should pin exact archive and manifest bytes independently of the downloaded bundle. Hash checks read bytes without loading pickle or model payloads. These local copies establish integrity against the repository pins. Issuer authenticity and retrieval authorization remain unknown.

Record custodian, approval reference, immutable source ID, manifest and archive digests, intended commit, allowed job identity, issue/expiry times and revocation policy. Retrieve only after protected approval. Reject expired, replaced, incomplete, or mismatched data before loading model or pickle files. Stage outside checkout/build context; validate again before guarded use and delete runner copies after the approved retention window. Replacement requires a new immutable version, approval and pinned digests, with rollback subject to the same authorization.

## Workflow security and attestation

The checked-in [offline workflow](../.github/workflows/module6-offline.yml) declares contents: read, pull_request targeting main and workflow_dispatch, with no pull_request_target, hosted artifact download or live job. Actions use mutable v4 references and checkout retains credentials by default. Fork PRs should stay on the credential-free offline path. Standard GitHub fork restrictions are subject to repository settings; live settings were not inspected. Protected branches/rulesets, environment reviewers, fork settings, repository visibility and artifact entitlements require owner verification. [GitHub token documentation](https://docs.github.com/en/actions/concepts/security/github_token)

Use a separately approved protected manual workflow at a reviewed commit. Restrict refs and environment approvals, pin actions to reviewed full commit IDs, disable checkout credential persistence and avoid running PR-provided code, artifacts or cache content. Keep artifact access read-only and scoped to the exact item. Review logs, retention and repository access, and use trusted runner isolation. Add permissions only to jobs that need them. If approved and available, GitHub artifact attestations use OIDC and attestation write permissions in the dedicated publishing job; no signing secret is proposed. [GitHub artifact attestation documentation](https://docs.github.com/en/actions/concepts/security/artifact-attestations)

| Property | Minimum verification |
|---|---|
| Integrity | Hash original bytes and the sealed sanitized evidence package; independently verify the digest. |
| Provenance | Record source/collector and version, repo/commit, workflow run and attempt, runner context, image and artifact IDs, run/scenario identity and timestamps. Strings supplied by a collector are self-reported. |
| Authenticity | Independent verifier validates an approved attestation for the exact package digest, expected issuer and allowlisted signer repository, workflow/ref, reviewed commit, event/environment and run binding. Reject missing or inconsistent claims. An equivalent approved signing mechanism must enforce the same policy. |
| Completeness | Verify phase coverage, bounded source ranges and per-scenario relationships. Missing or withheld evidence remains incomplete even if the package is authenticated. |

Attestation binds a subject and workflow identity. Trusted collection, isolation, and scenario correctness need their own evidence. No functioning mechanism or issuer policy was approved in this audit.

## Container and resource audit

The [test Dockerfile](../tests/module06.Dockerfile) uses python:3.11-slim. Compose uses cp-zookeeper:7.4.0, cp-kafka:7.4.0 and influxdb:2.7. All are mutable tags. Requirements have lower bounds for NumPy, FastAPI, Uvicorn, kafka-python, InfluxDB client and Pydantic. CPU Torch is a range and transitive installs lack a hash lock. Before live use pin platform image digests and lock wheel artifacts and hashes; record Docker/Compose and runtime versions, verify image IDs against an independently approved manifest, and inspect image-declared anonymous mounts. A local image ID check alone does not pin the registry source.

Compose builds with repo-root context; its Dockerfile-specific ignore list excludes common saved locations, but does not exclude .env or ml/saved_v2_a1. A clean reviewed context and explicit allowlist are live prerequisites. COPY boundaries alone do not protect material sent to a builder. Review actual context before build. Existing Compose requests read-only checkpoint-model and scaler bind mounts, a dedicated writable worker checkpoint volume with a read-only probe view, an internal project network, one-partition m6-test-input / m6-test-output and m6-test-bucket with test-only credentials. Validate the rendered config and actual runtime identities before use. No published ports or production destinations are part of the guarded configuration.

Planning reservations for a single run on a disposable Linux runner:

| Resource | Starting estimate |
|---|---|
| CPU / RAM | 4 logical CPU and 12 GiB available RAM; budget 2 GiB for CPU PyTorch/worker, 4 GiB for Kafka/ZooKeeper and 2 GiB for Influx, leaving 4 GiB for runner, probe and headroom. |
| Disk | 35 GiB available, including 25 GiB for Docker images/build cache/volumes, 5 GiB scratch and 5 GiB headroom including evidence. Check the Docker storage filesystem separately. |
| Evidence | 250 MiB per run, under protected access; retain 14 days provisionally pending owner policy. Keep per-command and source caps. |
| Time | Reserve 5 minutes for starting and checking the stack, plus measured scenario and cleanup budgets. Start no scenario unless enough time remains for evidence and cleanup. |

These are estimates, not measurements or changes to existing guards. Preflight fails closed before mutating commands on insufficient CPU/RAM, disk/quota, unsupported storage, absent artifact authorization, or unconfirmed daemon isolation. Measure startup peak, inference time and retained bytes on a separately approved rehearsal.

## Ownership and ASGI limits

Use unique project/run/scenario creation identity and an exclusive lease on an isolated daemon/context. The adapter validates exact project labels, IDs, pinned images, volume creation signatures, network membership, expected mount sources/destinations and access modes. Continuation must re-observe the exact previous resources and checkpoint volume, worker exit and artifact identity. Remove only proven exact targets and confirm absence. Failed or timed-out mutation, inconsistent state, unknown resources or lost lease blocks automatic cleanup. Labels are forgeable by a daemon administrator; volume names and timestamps are not immutable volume IDs. Approval requires a trusted context, no concurrent untrusted clients, a teardown deadline and operator recovery procedure. [Adapter review](MODULE6_PHASE2A12_EXECUTION_ADAPTER.md)

Phase 2A.13A sets stop and joins off the event loop with a default 30-second configurable bound. Lifespan raises when the daemon remains alive and does not take over its clients; the consumer remains owner of cleanup. The daemon may still be active after timeout, and process termination can interrupt it. Uvicorn's lifespan code reports shutdown failure, but that signal does not establish a nonzero process exit or reliable supervisor escalation for the deployed version. The production Dockerfile invokes Uvicorn directly and the requirements permit version drift. Pin and separately characterize the deployed server and supervisor with a blocked fake consumer, check actual status, and verify an outer deadline and escalation policy before relying on exit as evidence. [Uvicorn lifespan implementation](https://github.com/Kludex/uvicorn/blob/main/uvicorn/lifespan/on.py)

## Human approval gates

1. Custodian approves the source, license/access, manifest pins, expiry and retrieval identity.
2. Repository owner verifies protected ref/environment, pins workflow dependencies and approves evidence visibility and attestation policy.
3. Runner operator approves isolation, resource budget, image provenance, bounded process transport and incident/cleanup plan.
4. Acceptance owner reviews real probes, independent observations and scenario requirements, then explicitly authorizes one controlled run. The execution guard stays closed during this audit.

## Offline verification

Python AST parsing passed for 48 changed/untracked Python files. The verification Compose YAML and offline workflow YAML parsed. Compose CLI rendering was skipped because Docker was not found on PATH. No daemon was queried. Synthetic rendered-config guard checks passed 35 tests. Both local artifact comparisons passed. The unchanged execution guard exited 2. The expanded offline suite result is recorded below.

Expanded regression reproduced **729 passed and 5 passing subtests**, with zero failures, skips, deselections or pytest warnings. The selection matches Phase 2A.13A. Git diff and report whitespace checks passed.
