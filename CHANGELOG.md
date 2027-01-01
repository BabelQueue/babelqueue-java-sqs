# Changelog

All notable changes to `com.babelqueue:babelqueue-sqs` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.7.1] - 2026-12-29

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the package description and the README introduction use the canonical BabelQueue
  wording, and the README install snippet points at 1.7.1.

## [1.7.0] - 2026-12-19

### Changed

- AWS SDK for Java v2 BOM raised from 2.25.0 to 2.61.0. The BOM is imported in this artifact's `dependencyManagement`, so the
  `software.amazon.awssdk:sqs` version an application resolves by default rises with it; import your own AWS SDK BOM to
  choose another. No source or wire change (`schema_version` stays 1).
- Vendored conformance suite bumped 1.8.0 to 1.13.0 (CI pin included); the runner is unchanged and passes against it.
  Test-only change.

## [1.6.0] - 2026-12-05

Requires `babelqueue-core` 1.17.0 (was 1.15.0), so a body with a lone surrogate escape is poison (ADR-0045).

### Changed

- **The `dead_letter` unknown-URN strategy with no DLQ is no longer a silent delete (ADR-0044).** With no
  `deadLetterQueueUrl` the consumer degraded to `DeleteMessage` without a trace. It still never writes (nothing is
  ever sent to a DLQ while it is off), but it now writes exactly one warning through `System.Logger` (logger
  `com.babelqueue.sqs.SqsConsumer`, level `WARNING`) once the delete succeeded:
  `Terminal drop: reason=dead_letter_disabled meta_id=... trace_id=... queue=orders attempts=3`. A failed delete is
  reported as `SqsDeleteException` as before and does not warn; a failing log handler never reaches the poll loop.
- **Unchanged, by design (ADR-0044 decision 5):** SQS leaves the terminal decision to the broker, so the SDK deletes
  nothing and logs nothing for retry exhaustion, an unmapped URN under `fail`, or a poison or version-gated message with
  no DLQ queue; visibility expiry and the queue's `RedrivePolicy` own those paths, and they are not terminal drops.
  An explicit `delete` does not warn.

## [1.5.0] - 2026-11-03

### Added

- `SqsConsumer.Builder.deadLetterObserver(DeadLetterObserver)` (ADR-0039 section 5.1, opt-in): the observer is called
  once for every record this consumer **sends** to the configured `deadLetterQueueUrl` - a version-gated raw
  body (empty `reason`), a poison body (`poison`) and an unknown URN under `dead_letter` (`unknown_urn`) - after the
  send is confirmed and before the source message is deleted. The event carries the source queue (the
  envelope's `meta.queue` for an unknown URN, else the consumer's queue name; a poison or version-gated delivery
  always reports the consumer's queue), the DLQ queue name and the `dead_letter.reason`. The call is at-least-once:
  if the later `DeleteMessage` fails, the message is redelivered and sent again, and the observer is called again
  (a FIFO DLQ deduplicates the record, not the call). It is not called for a failed send, for a message left to the queue's
  native `RedrivePolicy` (no DLQ queue, or retries exhausted - the SDK does not dead-letter those), or for a
  `delete`/degraded drop. An observer that throws is logged and swallowed; the delete, release and DLQ outcome are
  unchanged. Unset (the default) behaviour is byte-for-byte unchanged. Wire format unchanged.
- Requires a `babelqueue-core` that carries `DeadLetterObserver` / `DeadLetterEvent` (core 1.15.0, the version this release pins).

## [1.4.1] - 2026-10-26

### Changed

- The poison DLQ block is built by `babelqueue-core` 1.14.0; no wire change. Requires `babelqueue-core` 1.14.0 (was 1.13.0).

## [1.4.0] - 2026-10-26

MINOR (ADR-0037): the consumer gains an opt-in BabelQueue DLQ and settles poison bodies and version-gated
deliveries on their first delivery. The envelope is unchanged (`schema_version` stays `1`).

### Added

- `SqsConsumer.Builder.deadLetterQueueUrl(url)` (opt-in, like the .NET `DeadLetterQueueUrl` and the Node
  `deadLetterQueueUrl`): the `<queue>-dlq` queue (a FIFO one is `<queue>-dlq.fifo`; the consumer sends it
  the queue name as message group and the SQS message id as deduplication id). "Dead-lettering on" means this
  URL is set. The queue must exist.
- With a DLQ queue set, the `dead_letter` unknown-URN strategy now writes the envelope, annotated with a
  `dead_letter` block (reason `unknown_urn`), to it and deletes the message only after the send succeeded.
  Without one it still degrades to `delete`.

### Changed (behaviour)

- **Poison body** (not JSON, not an envelope, no valid identity, or an unsupported `meta.schema_version`):
  never handed to a handler and never retried. With a DLQ queue it is sent as the ADR-0035 record
  (`PoisonRecord`, `reason: "poison"`, `original_queue` = this queue) and deleted **only after** the send
  succeeded; a failed send leaves it unsettled and is reported. Under an explicit `delete` strategy it is
  deleted. With no DLQ queue nothing changes: it is reported and left to the queue's `RedrivePolicy`.
- **Version-gated delivery** (`bq-schema-version` present, not blank, not `1`): settled on the first delivery,
  body never decoded, no handler or hook, no retry. With a DLQ queue the **raw body, byte for byte** (no
  `dead_letter` block) is sent to it and the message deleted only after the send succeeded (a failed send
  leaves it unsettled, so the write is retried on redelivery); under an explicit `delete` strategy it is
  deleted (**dropped**); with no DLQ queue nothing changes (reported, not deleted, native redrive).
- The poison and version-gate rules read only the **explicitly configured** `unknownUrnStrategy`
  (`fail` when none is set). An `onUnknownUrn` hook, and the `delete` it implies for an unknown URN, no
  longer reach them: a hook-only consumer never drops a poison or version-gated delivery silently (owner
  decision, 2026-10-25: the poison route reads only the explicitly configured strategy, like the version
  gate). The unknown-URN path is unchanged.
- Built against `babelqueue-core` 1.13.0 (`PoisonRecord`), unchanged.
- Vendored the cross-SDK conformance suite v1.8.0 (`version_gate_sqs`, `poison_dlq` runners added) and moved
  the CI pin to it.

### Docs

- The BabelQueue DLQ on SQS is `<queue>-dlq` (FIFO `<queue>-dlq.fifo`), not `<queue>.dlq`: an SQS queue name cannot contain a dot (ADR-0037 decision 7). README and Javadoc only; `deadLetterQueueUrl` is an explicit URL, so no code change.

## [1.3.0] - 2026-10-24

### Added

- `SqsConsumer.Builder` now exposes the shared retry-backoff parameters (ADR-0034 §9):
  `retryBackoff(seconds)`, `retryBackoffMultiplier(m)`, `retryBackoffMax(seconds)` and
  `retryJitter("none" | "full")` (the jitter name is trimmed and matched case-insensitively, like the
  core `RetryBackoff`). The visibility timeout on a handler failure is
  `min(max, base * multiplier^(n-1))` (n = receives so far, 1-based), optionally `uniform(0, d(n))`,
  rounded up to a whole second and clamped to 0-43200. `releaseDelaySeconds(int)` stays as the alias
  of the base, so the defaults (multiplier 1, no cap, no jitter) keep the constant release delay.
  A zero base delay stays `0` even when `multiplier^(n-1)` overflows to infinity.
  Implemented locally in the consumer: this module now builds against `babelqueue-core` 1.13.0.

### Changed

- Vendored the cross-SDK conformance suite v1.6.0 (no SQS case changed) and pinned `fetch.sh` by
  SHA-256 (`BQ_FETCH_SH_SHA256`) in the CI workflow.

## [1.2.1] - 2026-10-10

### Fixed

- `SqsConsumer` now applies the §3.7 schema-version gate **before** decoding the body: when the
  `bq-schema-version` message attribute is present and is not the supported version (`1`), the body is
  never decoded and the handler is never called; the message is reported via `onError` (with a `null`
  envelope) and is **not** deleted, so SQS redrives it to the DLQ. A missing or blank attribute (empty or
  ASCII-whitespace-only) keeps the existing decode path. Cross-SDK parity (GR-5): the value is compared
  exactly, with no trimming.
- `onError` may now receive a `null` envelope for a schema-version gate rejection (the body is not decoded, so
  there is no envelope); callbacks that dereference the envelope should null-check it.

## [1.2.0] - 2026-10-03

MINOR release: the failure path's behaviour and the public `Builder` API change.

### Changed
- **Release now follows broker-bindings.md §3 — behaviour change.** A throwing handler's
  message is always released with `ChangeMessageVisibility(ReceiptHandle, VisibilityTimeout =
  backoff)` instead of being left to wait out the queue's full visibility timeout; it is still
  never deleted. The backoff is the new `Builder.releaseDelaySeconds(int)`, **default `0` =
  redeliver now**. Previously a failing message reappeared only after the visibility timeout
  (e.g. 30 s). Set `releaseDelaySeconds(N)` to keep a delay between attempts.
- **Poison-loop risk.** With the default `0`, a message that fails permanently is redelivered on
  every receive, and a short outage can burn through `maxReceiveCount` in under a second.
  **Configure a `RedrivePolicy` on the queue** (`deadLetterTargetArn` + `maxReceiveCount`) so SQS
  moves such a message to a native DLQ, and pick a non-zero `releaseDelaySeconds` if the
  handler depends on something that can be briefly unavailable.
- Out-of-range delays are **clamped** to 0–43200 s (the SQS 12 h cap), like the Go and Python
  transports; they no longer throw.
- Require `com.babelqueue:babelqueue-core 1.8.0` (unknown-key preservation, `Envelope.withAttempts`).

### Fixed
- A failed `DeleteMessage` after a **successful** handler (throttling, network, stale receipt
  handle) is no longer treated as a handler failure: it is reported to `onError` as the new
  `SqsDeleteException` (broker error as its cause) and the message is **not** released, so it
  is redelivered only after its visibility timeout instead of immediately. The same applies to
  the `delete`/`dead_letter` unknown-URN strategies; a failed delete never escapes `poll()`.
- A failed release (`ChangeMessageVisibility` rejected: stale receipt handle, throttling,
  network) no longer escapes `poll()`/`run()`. The handler error is reported to `onError`
  first, then the release error; the batch continues and SQS still redelivers the message
  once its visibility timeout expires.
- `attempts` reconciliation now preserves unknown top-level / `meta` keys (core 1.8.0 extras),
  so a newer producer's additions reach the handler unchanged.

### Added
- **Unknown-URN strategy** (`Builder.unknownUrnStrategy(String)`, `fail` | `delete` |
  `release` | `dead_letter`, the core `UnknownUrnStrategy` names). `release` calls
  `ChangeMessageVisibility` with `Builder.unknownUrnReleaseDelaySeconds(int)` (**default `0`**,
  matching the Python and Node transports; clamped to 0–43200); `dead_letter` degrades to
  `delete` (this transport has no DLQ publisher — the contract's "DLQ disabled" rule). Default
  stays backward compatible: `fail`, or `delete` when only `onUnknownUrn` is set.
  `onUnknownUrn` is now invoked before every strategy.
- `SqsConsumer.MAX_VISIBILITY_TIMEOUT_SECONDS` (43200).
- `.github/dependabot.yml` (Maven + GitHub Actions, weekly).

## [1.1.0] - 2026-06-21

### Added
- **OpenTelemetry `traceparent` transport wiring (ADR-0028, v0.2).** `SqsPublisher`
  gains `publishWithHeaders(Envelope, Map<String,String>)` — the produce-side seam the
  optional core `com.babelqueue.otel.HeaderSender` wires to: out-of-band headers (e.g. a
  W3C `traceparent`) ride on the SQS `MessageAttributes` channel **beside** the contract
  `bq-*` attributes (`SqsAttributes.projectWithHeaders`: the contract projection wins a
  key collision, merge in sorted order, bounded by the SQS 10-attribute cap), never inside
  the frozen envelope (GR-1). New `SqsHeaders.of(Message)` surfaces a delivered message's
  attributes as a `Map<String,String>`, the consume-side seam for
  `Tracing.wrapHandler(tracer, handler, Supplier)`, so a carried `traceparent` makes the
  consumer span a true child of the producer span. A header-less publish is byte-identical
  to before; `trace_id` is preserved (GR-4); `schema_version` stays **1**. No new runtime
  dependency — the header seam is a plain `Map<String,String>`; OpenTelemetry is needed
  only by callers who opt in.

### Changed
- Require `com.babelqueue:babelqueue-core 1.5.0` (the out-of-band header-carrier seam).

## [1.0.0] - 2026-06-12

### Added
- Initial release. An Amazon SQS transport on `babelqueue-core` + AWS SDK for Java v2:
  `SqsPublisher` (canonical-envelope `SendMessage` with the §3 `MessageAttributes`
  projection — `bq-job`/`bq-trace-id`/`bq-message-id`/`bq-schema-version`/
  `bq-source-lang`/`bq-created-at`; FIFO group/dedup) and `SqsConsumer` (long-poll
  receive → URN-routed `BabelHandler`s → `DeleteMessage`; SQS-native visibility-timeout
  retry; `attempts` reconciled to `ApproximateReceiveCount − 1`, never lowering a
  runtime-incremented count; `onError`/`onUnknownUrn` hooks). Java 17, JUnit 5, JaCoCo
  ≥90% line coverage (currently ~94%); unit tests run against a fake `SqsClient` (no AWS,
  no network). The envelope is unchanged (`schema_version: 1`); SQS is purely additive.

[Unreleased]: https://github.com/BabelQueue/babelqueue-java-sqs/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/BabelQueue/babelqueue-java-sqs/releases/tag/v1.0.0
