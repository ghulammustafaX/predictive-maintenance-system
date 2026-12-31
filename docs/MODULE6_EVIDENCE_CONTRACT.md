# Module 06 canonical evidence contract — offline V1

`module06-evidence-v1` is an offline normalization and consistency contract, not an authenticated attestation or real-service acceptance mechanism. The real runner remains disabled. The normalizer is in [`tests/module06_evidence_contract.py`](../tests/module06_evidence_contract.py); it consumes the existing collector envelopes rather than changing the V1 service or checkpoint format.

## Contract fields

`CanonicalEvidence` contains `schema_version`, `run_id`, `scenario_id`, optional `repository_commit`, `origin`, `environment`, five ordered `observations`, `integrity_status`, `authenticity_status`, and `collection_completeness`. The commit is present only when all supplied sources report the same syntactically valid 40-character commit; it remains self-reported. `origin` retains `synthetic`, `mock`, `locally_observed` or `hosted_observed`; an empty collection uses `unknown`. Origin and commit never establish trust.

Each `SourceObservation` has source kind (`kafka`, `sqlite`, `influx`, `docker`, `artifacts`), status (`collected`, `missing`, `invalid`, `truncated`), source identity, collector version, collection timestamp normalized to UTC, raw-byte SHA-256, normalized payload and explicit missing-field names. A missing source has no fabricated payload, identity, hash or timestamp. Unknown collector versions, duplicate source kinds, inconsistent run/scenario IDs, conflicting origins/environments/commits, invalid collection timestamps and raw hash mismatches are rejected. `invalid` is a failure; `missing` and `truncated` are incomplete. The dataclasses are shallowly frozen; their nested Python values are not an authenticated immutable archive.

`verified_raw_hashes` means only that the present original bytes match the accompanying digest. It does not authenticate metadata, establish runtime isolation or prove a collector used the claimed source. Integrity is `partial` if any of the five sources is missing or not collected. `authenticity_status` is always `unverified`; no input flag, signature string or claimed workflow can upgrade it. Collection is `complete` only if all five sources are collected, source-required fields are present and all sources report a syntactically matching commit. This is structural completeness, **not** scenario acceptance or authenticity. Contradictory or untrusted but structurally complete evidence cannot establish PASS.

## Normalization and source interfaces

The existing `Envelope` retains the exact raw JSON bytes and their digest. The canonical object holds normalized values derived from them; preserve the original envelope for byte-level audit. UTC timestamp normalization changes representation, not the original bytes. Unknown or malformed timestamps are rejected; missing timestamps remain incomplete. JSON parser limits, duplicate-key and non-finite-number checks remain in the existing collector layer.

| Source | Accepted existing shapes and mapping | Deliberately unresolved fields |
| --- | --- | --- |
| Kafka | Existing bundle `produced_records`, parsed `outputs`, `last_record` and `details`; or read-only adapter `records` with topic, partition, offset, key hex and wire payload hash. Source timestamp fields in parsed output payloads normalize to UTC. | Wire hashes do not yield decoded payloads, generated records, direct inference, or scenario details. An adapter-only observation lists these as missing; no fake output or input record is created. The single-source prototype does not independently combine input and output topic observations. |
| SQLite | V1 checkpoint directly, or the `sqlite_observe` wrapper's `checkpoint` and accompanying metadata. `offset` is last processed input offset. | V1 does not prove per-vector provenance; feature order may be missing. Read-only observation does not prove a live volume or source authenticity. |
| InfluxDB | Adapter `measurement`/`timestamp` with nested `tags` and `fields`, or the earlier flat fixture. Both normalize to nested `measurement`, UTC `timestamp`, `tags`, `fields`. | Existing V1 points do not contain `prediction_id`; no ID is invented. Missing tags or prediction fields are recorded as missing. |
| Docker | Earlier flat state/exit fields or adapter state dictionary; an observed `State.ExitCode` maps to `exit_code` only when supplied, and conflicting duplicates are rejected. | Group, cleanup, provenance, image authorization and mount source are not inferred from a name or boolean. Runtime ownership is unverified. |
| Artifacts | Existing model, scaler, statistics and feature-count values are retained. | Adapter-only manifest hash is not renamed into a claimed manifest identity; absent feature order/version/identity remain missing. Mount verification and trusted signer evidence are separate. |

Kafka `committed_offset` is the next input offset and SQLite `checkpoint.offset` is the last processed offset. When both are supplied, a committed offset ahead of `C+1` is contradictory; `None` is preserved, never converted to zero. Additional scenario-dependent cases remain the responsibility of the V1 verifier. A checkpoint at C=0 and missing K is not automatically recoverable.

Cross-source normalization checks explicitly available topic, partition, group and model/artifact-version identities; it does not claim relationships that are absent. Source identity must match the supplied source type/observed target. Normalization does not validate a live Docker context, authenticate a broker or infer completion from the number of messages.

## Verifier integration and compatibility

`verify_collected` first normalizes the typed bundle and then runs the previous strict `unpack` checks before projecting canonical source fields to the existing 15 V1 scenario verifiers. The old dictionary-based `verify` remains only for offline consistency checks and cannot produce real PASS. Synthetic/mock origin is preserved. An apparently observed origin is also untrusted and all otherwise consistent cases return INCOMPLETE. Contradictory evidence returns FAIL; missing or truncated evidence returns INCOMPLETE. The runner's existing acceptance-facing typed path uses `verify_collected`; `--execute` remains disabled.

One compatibility correction is explicit: the actual service writes Influx `unit_id` as a tag string while a Kafka payload may contain an integer. The verifier compares their exact string representations (`1` and `"1"` match; `"2"` does not). This preserves the required engine-identity equality rather than changing it to numeric equivalence; tests cover the accepted and rejected cases.

The earlier synthetic fixture timestamps such as `t30` were changed to explicit UTC timestamps because they were not parseable source timestamps. Assertions remain intact. The real service output shape, checkpoint schema, feature order and model artifacts are unchanged.

## Known gaps and trust boundary

The source envelope, origin, commit, timestamp, status and integrity hash can all be fabricated by a caller or injected test double. No approved signed attestation or isolated live runner is wired in. This normalizer does not ensure source collection was exhaustive, coordinate a consistent snapshot across services, enforce external operation timeouts, authenticate container image/mounts or safely authorize cleanup. It cannot transform Kafka wire hashes into prediction payloads, reconstruct V1 historical vector provenance, or turn a failing/ambiguous first-record recovery into a successful recovery. V1 duplicate/out-of-order, gap reset and replay checks still require complete phase-specific evidence.

All 15 real-service scenarios remain INCOMPLETE. Future real acceptance requires separately approved isolated execution, trusted artifact delivery and attestation, runtime ownership validation, bounded collection and cleanup, scenario handlers, full source evidence and reviewed verification. No production service, checkpoint writer, V2 mechanism or artifact is changed by this contract.
