# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Add opt-in synchronous durability for single-record and batch HTTP writes with `x-reduct-sync-write: true`, [#1747](https://github.com/reductstore/reductstore/pull/1747)
- Add key-prefix Zenoh bucket routing and multiple key expression support, [PR-1667](https://github.com/reductstore/reductstore/pull/1667)

### Fixed

- Coerce values of the `#strict` query directive with the same rules as condition values, [PR-1721](https://github.com/reductstore/reductstore/pull/1721)
- Skip publication cycle for clean entry compaction, [PR-1704](https://github.com/reductstore/reductstore/pull/1704)
- Hide retained attachment versions after removal so attachment listings do not expose deleted keys, [PR-1723](https://github.com/reductstore/reductstore/pull/1723)
- Preserve acknowledged records across power loss by locally syncing pu- Prevent replica index refreshes from blocking unrelated cached file reads, [PR-1713](https://github.com/reductstore/reductstore/pull/1713)
- Retain the previous attachment version during replacement so replica listings cannot observe a missing attachment key, [PR-1712](https://github.com/reductstore/reductstore/pull/1712)
- Retry replica queries after reloading indexes that disagree with cached block descriptors, [PR-1706](https://github.com/reductstore/reductstore/pull/1706)
- Keep replica reads responsive while refreshed block indexes invalidate remote cache files, [PR-1703](https://github.com/reductstore/reductstore/pull/1703)
- Validate restored replica block indexes against their publication marker so stale cached indexes cannot hide attachments, [PR-1701](https://github.com/reductstore/reductstore/pull/1701)
- Preserve the system log capture sink when logger initialization is repeated, [PR-1697](https://github.com/reductstore/reductstore/pull/1697)
- Prevent admitted mutations from escaping the publication sync snapshot and leaving pending remote mutations, [#1695](https://github.com/reductstore/reductstore/pull/1695)
- Bind each ready entry publication marker to its exact block index so read-only replicas reject stale cached indexes, [PR-1671](https://github.com/reductstore/reductstore/pull/1671)
- Avoid blocking update mutations while a scheduled publication synchronizes its current batch, [PR-1666](https://github.com/reductstore/reductstore/pull/1666)
- Prevent remote cache eviction from unlinking files while they are being accessed, [PR-1665](https://github.com/reductstore/reductstore/pull/1665)
- Preserve the last committed attachment when its replacement write fails, [#1664](https://github.com/reductstore/reductstore/pull/1664)
- Preserve retained record payloads when removing records before an active publication batch is committed, [PR-1663](https://github.com/reductstore/reductstore/pull/1663)
- Prevent idle publication from blocking reads after write bursts, [#1657](https://github.com/reductstore/reductstore/pull/1657)
- Limit disk usage of decompressed blocks across all entries (`RS_ENGINE_DECOMPRESS_CACHE_SIZE`, default 1GB) and clean up expired, partial and leftover files, [PR-1640](https://github.com/reductstore/reductstore/pull/1640) by @ragen1337
- Recover read-only replicas from stale compressed block cache entries without returning HTTP 500, [PR-1643](https://github.com/reductstore/reductstore/pull/1643)
- Keep decompressed files on disk while they are read, so eviction from the decompression cache doesn't break reads of compressed records, [PR-1660](https://github.com/reductstore/reductstore/pull/1660) by @ragen1337

### Changed

- Improve remote-storage startup and scheduled synchronization with bounded concurrency and fewer metadata requests, [#1794](https://github.com/reductstore/reductstore/pull/1794)
- Raise the minimum supported Rust version to 1.95 and update `parking_lot` to 0.13.0, [PR-1763](https://github.com/reductstore/reductstore/pull/1763)

### Internal

- Remove coordinated mutation publication and file-cache transaction batches, [PR-1780](https://github.com/reductstore/reductstore/pull/1780)
- Replace the global file cache singleton with a cache injected through storage components, [PR-1661](https://github.com/reductstore/reductstore/pull/1661)
- Verify rebuilt block indexes remain synchronized and restore cleanly after restart, [PR-1649](https://github.com/reductstore/reductstore/pull/1649) by @shubhambhar007
- Publish completed mutation bursts after a short idle period to restore update-after-write throughput, [PR-1647](https://github.com/reductstore/reductstore/pull/1647)
- Batch entry mutations until cache compaction publishes them, [PR-1646](https://github.com/reductstore/reductstore/pull/1646)
- Use the shared ReductStore Debian base image for runtime containers, [PR-1639](https://github.com/reductstore/reductstore/pull/1639)
- Publish entry mutations atomically for read-only replicas, [PR-1637](https://github.com/reductstore/reductstore/pull/1637) by @atimin
- Replace formatted `ReductError` constructors with error macros, [PR-1631](https://github.com/reductstore/reductstore/pull/1631) by @vintcessun

## 1.21.11 - 2026-12-18

### Fixed

- Prevent replication batches with repeated record timestamps from failing with HTTP 422, [#1777](https://github.com/reductstore/reductstore/pull/1777)

## 1.21.10 - 2026-12-15

### Fixed

- Preserve replication transactions after interrupted batch requests and allow retrying interrupted writes, [#1774](https://github.com/reductstore/reductstore/pull/1774)

### Changed

- Update Rust dependencies, [PR-1775](https://github.com/reductstore/reductstore/pull/1775)

## 1.21.9 - 2026-12-08

### Fixed

- Reduce write contention for buckets with FIFO quotas using an estimated bucket size, [#1761](https://github.com/reductstore/reductstore/pull/1761)

### Changed

- Update Rust dependencies, [PR-1762](https://github.com/reductstore/reductstore/pull/1762)

## 1.21.8 - 2026-11-23

### Fixed

- Include records from earlier overlapping blocks in historical queries after out-of-order writes, [#1746](https://github.com/reductstore/reductstore/pull/1746)
- Preserve the original storage block for historical query context records to avoid false `NotFound` errors when reading content across block boundaries, [#1735](https://github.com/reductstore/reductstore/pull/1735)

## 1.21.7 - 2026-11-13

### Fixed

- Return historical query records in timestamp order across overlapping blocks without loading unrelated block descriptors, [PR-1731](https://github.com/reductstore/reductstore/pull/1731)

## 1.21.6 - 2026-11-13

### Fixed

- Reduce memory usage when reading compressed blocks by streaming decompression, [PR-1728](https://github.com/reductstore/reductstore/pull/1728)
- Avoid loading older blocks when updating labels of missing records, [PR-1726](https://github.com/reductstore/reductstore/pull/1726)

### Changed

- Update Rust dependencies, [PR-1729](https://github.com/reductstore/reductstore/pull/1729)

## 1.21.5 - 2026-10-27

### Fixed

- Persist system events when instance or event names contain characters unsupported by storage entry paths, [PR-1699](https://github.com/reductstore/reductstore/pull/1699)

### Changed

- Update Rust dependencies, [PR-1700](https://github.com/reductstore/reductstore/pull/1700)

## 1.21.4 - 2026-10-21

### Fixed

- Return HTTP 404 instead of panicking when a record is removed between lookup and read, [PR-1684](https://github.com/reductstore/reductstore/pull/1684) by @mjcarroll

## 1.21.3 - 2026-10-16

### Fixed

- Prevent FIFO quota cleanup from blocking storage info requests during slow block deletion, [PR-1673](https://github.com/reductstore/reductstore/pull/1673)

## 1.21.2 - 2026-10-08

### Fixed

- Preserve direct reads and historical queries for belated records written after their target block is full, [PR-1653](https://github.com/reductstore/reductstore/pull/1653)

### Internal

- Use the shared ReductStore Debian base image for stable runtime containers, [PR-1654](https://github.com/reductstore/reductstore/pull/1654)

## 1.21.1 - 2026-09-22

### Changes

- Allow runtime updates to the license reported by `/api/v1/info`, [PR-1621](https://github.com/reductstore/reductstore/pull/1621)

## 1.21.0 - 2026-09-17

### Breaking Changes

- To support compliance with the EU Cyber Resilience Act (CRA), standalone instances must now explicitly configure authentication with exactly one of RS_API_TOKEN or RS_INIT_API_TOKEN, or set RS_DISABLE_AUTH=true. Read-only replica behavior is unchanged, [PR-1573](https://github.com/reductstore/reductstore/pull/1573) by @rohankumardubey

### Added

- Add a snap content interface plug for read-only configuration snaps, [PR-1613](https://github.com/reductstore/reductstore/pull/1613)
- Send `x-reduct-node-id`, `x-reduct-store-id`, and `x-reduct-license-hash` headers with replication requests, enforcing matching commercial licenses, device limits, and one active node identity per capped device on receivers, [Issue-1580](https://github.com/reductstore/reductstore/issues/1580), [#1611](https://github.com/reductstore/reductstore/pull/1611) by @atimin
- Persist a deployment UUID in `.uuid` on the configured filesystem, S3, or Azure Blob storage, [PR-1606](https://github.com/reductstore/reductstore/pull/1606) by @anthonycvn
- Expose the effective instance name and role in the `/api/v1/info` response, [PR-1569](https://github.com/reductstore/reductstore/pull/1569) by @lntutor
- Automatically create missing destination buckets during replication, [PR-1539](https://github.com/reductstore/reductstore/pull/1539) by @rohankumardubey
- Add a replication `compression` setting (`none`, `zstd`, `gzip`, default `none`) that compresses batch payloads during transfer using HTTP `Content-Encoding`, [Issue-1348](https://github.com/reductstore/reductstore/issues/1348) by @DibbayajyotiRoy
- Add a `processing_interval` setting to lifecycle policies that bounds how much data time a single run processes (defaults to `24 * interval` when unset), configurable via the API and `RS_LIFECYCLE_<ID>_PROCESSING_INTERVAL`, [PR-1549](https://github.com/reductstore/reductstore/pull/1549) by @Harshal875
- Configure server-wide default bucket settings with `RS_DEFAULTS_BUCKET_*` environment variables, [PR-1535](https://github.com/reductstore/reductstore/pull/1535) by @rohankumardubey
- Reject record writes before writing when the data folder filesystem has insufficient free disk space, in addition to the existing quota check, [PR-1525](https://github.com/reductstore/reductstore/pull/1525)
- Support glob-like entry patterns in lifecycle task filters, including path-aware `*` and `**` wildcards and exclusion patterns, [PR-1526](https://github.com/reductstore/reductstore/pull/1526) by @upuddu
- Support glob-like entry patterns in replication filters, including path-aware `*` and `**` wildcards and exclusion patterns, [PR-1507](https://github.com/reductstore/reductstore/issues/1507) by @rohankumardubey
- Support glob-like entry patterns in query entry filters, including path-aware `*` and `**` wildcards and exclusion patterns, [PR-1506](https://github.com/reductstore/reductstore/pull/1506) by @gitcommit90
- Add CI vulnerability scanning for Rust dependencies and Docker images, gating image publishing on fixed high-severity container findings, [PR-1500](https://github.com/reductstore/reductstore/pull/1500)
- Emit per-bucket usage statistics as system events under `usage/<instance>/<bucket>` alongside the existing instance total, and add `written_entries`, `read_entries`, and `record_count` fields to usage events, [PR-1474](https://github.com/reductstore/reductstore/pull/1474) by @DibbayajyotiRoy
- Add a replication `dst_prefix` setting to write replicated records under a destination entry prefix, [PR-1486](https://github.com/reductstore/reductstore/pull/1486) by @rohankumardubey
- Capture the instance's own log messages to `$system/logs/<instance>/messages` as system events with a `level` severity label, configurable via `RS_SYSTEM_EVENTS_LOG_LEVEL` (default `WARN`, `OFF` to disable), [PR-1481](https://github.com/reductstore/reductstore/pull/1481) by @DibbayajyotiRoy

### Changed

- Update Web Console to v1.17.2, [PR-1615](https://github.com/reductstore/reductstore/pull/1615)
- Update Web Console to v1.16.0, [PR-1607](https://github.com/reductstore/reductstore/pull/1607)
- Default `RS_SYSTEM_EVENTS_QUOTA_SIZE` to 10 GB when it is not set, [PR-1556](https://github.com/reductstore/reductstore/pull/1556) by @LordAizen1
- Allow fork pull request CI to run without protobuf setup tokens or Docker Hub credentials by vendoring `protoc` and making Docker login optional, [PR-1532](https://github.com/reductstore/reductstore/pull/1532)
- Pipelined replication batch sending to overlap preparing the next batch with sending the current one, [PR-1527](https://github.com/reductstore/reductstore/pull/1527) by @DibbayajyotiRoy (based on [PR-1415](https://github.com/reductstore/reductstore/pull/1415) by @FirasCh3)
- Split block manager storage logic into smaller modules by responsibility, [PR-1503](https://github.com/reductstore/reductstore/pull/1503) by @rohankumardubey
- Refresh contributor onboarding docs to validate branch builds locally and add `@gitcommit90` to the README contributor wall, [PR-1511](https://github.com/reductstore/reductstore/pull/1511)
- Unify `$system` event handling under `syslog`: move all event production (audit, usage, lifecycle, replication, logs) into the module behind a single system event logger with one shared writer and sink (no change to the stored record format), [PR-1496](https://github.com/reductstore/reductstore/pull/1496) by @DibbayajyotiRoy

### Fixed

- Fix the `#[task]` proc macro build after the `syn` 3 update by ignoring newly added `ItemFn` fields, update `h2` to resolve RUSTSEC-2026-0258 in CI, and suppress the current Debian base-image CVE until a fixed image digest is available, [PR-1598](https://github.com/reductstore/reductstore/pull/1598)
- Avoid blocking `$system` event replication notifications while a replication task is being created, updated, or has its mode changed, by using shared outer replication repository access for those operations instead of exclusive access, the same pattern already used for removal, [PR-1594](https://github.com/reductstore/reductstore/pull/1594) by @vjymisal0
- Avoid a lock inversion when deleting a replication task that emits final `$system` diagnostics by using shared outer replication repository access for removal and transaction notifications, [PR-1572](https://github.com/reductstore/reductstore/pull/1572)
- Replicate internal `$system` events when `$system` is a replication source by notifying replication from the system-event writer; to prevent feedback loops, diagnostics of a `$system`-source replication and log messages from the replication module are excluded, [PR-1567](https://github.com/reductstore/reductstore/pull/1567) by @DibbayajyotiRoy
- Treat the `$system` bucket as provisioned so it cannot be removed through the API, and reapply `RS_SYSTEM_EVENTS_QUOTA_SIZE` on startup instead of only at first creation, [PR-1557](https://github.com/reductstore/reductstore/pull/1557) by @LordAizen1
- Resolve client IP from multi-hop RFC 7239 `Forwarded` headers so token IP allowlists compare against the real client instead of the proxy, [PR-1546](https://github.com/reductstore/reductstore/pull/1546) by @LordAizen1
- Normalize bucket history timestamps when only attachment metadata entries contain records, [PR-1534](https://github.com/reductstore/reductstore/pull/1534)

### Removed

- Remove deprecated `each_n` query and replication API field; use the `$each_n` operator in the `when` condition instead, [Issue-1359](https://github.com/reductstore/reductstore/issues/1359), [PR-1555](https://github.com/reductstore/reductstore/pull/1555)
- `include` and `exclude` parameters in `QueryBuilder` and `ReplicationSettings` are removed, [PR-1497](https://github.com/reductstore/reductstore/pull/1497) by @vbmade2000
- `each_s` parameter in `QueryBuilder` and `ReplicationSettings` are removed, [PR-1414](https://github.com/reductstore/reductstore/pull/1414) by @vbmade2000
- `limit` parameter in `QueryEntry` is removed, [PR-1414](https://github.com/reductstore/reductstore/pull/1548) by @vbmade2000

## 1.20.11 - 2026-08-05

### Security

- Invalidate cached bearer credentials after token rotation and store rotated secrets as salted hashes, [CVE-2026-90667](https://github.com/reductstore/reductstore/security/advisories/GHSA-cg68-3m38-wq4c)

## 1.20.10 - 2026-07-29

### Fixed

- Remove compressed block files and decompression cache entries during FIFO quota eviction, [PR-1578](https://github.com/reductstore/reductstore/pull/1578)

## 1.20.9 - 2026-07-08

### Fixed

- Restore plain type conversions for `ReductError` to keep downstream `Result<_, ReductError>` APIs compatible, [PR-1529](https://github.com/reductstore/reductstore/pull/1529)

## 1.20.8 - 2026-07-07

### Fixed

- Add source field to `ReductError` and improve error handling in `BlockManager::remove_records` to detect and mark corrupted blocks, [PR-1519](https://github.com/reductstore/reductstore/pull/1519)
- Fix read-only replica block reads when compressed index state arrives before compressed block files and make replica cache invalidation for block variants fault-tolerant, [PR-1523](https://github.com/reductstore/reductstore/pull/1523)

## 1.20.7 - 2026-06-30

### Fixed

- Distinguish stale block indexes from corrupted descriptors by persisting block descriptor versions and corruption flags, [PR-1495](https://github.com/reductstore/reductstore/pull/1495)
- Persist corrupted blocks in the storage index and skip them during active lifecycle, query, read, write, and compression operations, [PR-1494](https://github.com/reductstore/reductstore/pull/1494)
- Keep read-only replica buckets visible when transient cached block state prevents entry restore or reads, [PR-1492](https://github.com/reductstore/reductstore/pull/1492)
- Remove redundant `error_code` and `error_message` fields from newly written `lifecycle_run` diagnostics and keep top-level `status` / `message` as the canonical failure metadata, [PR-1491](https://github.com/reductstore/reductstore/pull/1491)

## 1.20.6 - 2026-06-25

### Fixed

- Copy CA certificates into the runtime image so HTTPS clients can validate TLS certificates, [PR-1479](https://github.com/reductstore/reductstore/pull/1479)

## 1.20.5 - 2026-06-25

### Fixed

- Install CA certificates in the build image to prevent TLS validation failures for HTTPS clients, [PR-1478](https://github.com/reductstore/reductstore/pull/1478)

## 1.20.4 - 2026-06-25

### Fixed

- Keep lifecycle compression running when individual blocks fail and sync compressed block files and indexes to avoid inconsistent restores, [PR-1477](https://github.com/reductstore/reductstore/pull/1477)

## 1.20.3 - 2026-06-23

### Fixed

- Throttle lifecycle delete and compression runs using progress persisted in existing lifecycle system event stats [PR-1475](https://github.com/reductstore/reductstore/pull/1475)
- Report both processed record and block counts for lifecycle compression events, [PR-1470](https://github.com/reductstore/reductstore/pull/1470) by @rohankumardubey

## 1.20.2 - 2026-06-18

### Changed

- Update Web Console to v1.15.1, [PR-1462](https://github.com/reductstore/reductstore/pull/1462)

### Fixed

- Disable storage integrity checks for read-only replica instances so they do not attempt local index rebuilds, [PR-1461](https://github.com/reductstore/reductstore/pull/1461)
- Force synchronization of cache during shutdown to ensure data consistency, [PR-1459](https://github.com/reductstore/reductstore/pull/1459)

## 1.20.1 - 2026-06-17

### Fixed

- Remove replication transaction log files when deleting a replication while preserving system diagnostics entries, [PR-1458](https://github.com/reductstore/reductstore/pull/1458)
- Reject storage mutations for buckets and entries that are already being deleted, including writes, settings updates, record updates/removals, query removals, and bucket renames, [PR-1456](https://github.com/reductstore/reductstore/pull/1456)
- Prevent repeated compaction and sync failures for entries whose storage folders disappeared during deletion by making entry removal idempotent and cleaning up stale in-memory state, [PR-1454](https://github.com/reductstore/reductstore/pull/1454)
- Fix replication diagnostics timestamp conflicts and recover corrupted transaction logs created on demand for `$meta` notifications, [PR-1452](https://github.com/reductstore/reductstore/pull/1452)

## 1.20.0 - 2026-06-16

### Breaking Changes

- Send lifecycle run diagnostics and audit events to the `$system` bucket with configurable system event storage, [PR-1399](https://github.com/reductstore/reductstore/pull/1399)

### Added

- Write usage statistics every 60 seconds as system events to the `$system` bucket under `usage/<instance>/total`, counting read/write traffic at the storage engine level and snapshotting storage totals at each flush, [PR-1431](https://github.com/reductstore/reductstore/pull/1431) by @DibbayajyotiRoy
- Add lifecycle compression action to compress old persisted blocks before deletion, including transparent compressed-block reads and decompression on writes, [PR-1427](https://github.com/reductstore/reductstore/pull/1427)
- Periodically write aggregated replication diagnostics as system events to the `$system` bucket under `replications/<instance>/<replication-name>`, aggregated per status code and flushed on status change, idle window, or time cap, [PR-1417](https://github.com/reductstore/reductstore/pull/1417) by @DibbayajyotiRoy
- Accept `x-reduct-content-length` as an alternative to `Content-Length` for browser streaming via the Fetch API, [PR-1411](https://github.com/reductstore/reductstore/pull/1411)
- Pass attachment key-value maps to extensions instead of selecting a single attachment key, [PR-1383](https://github.com/reductstore/reductstore/pull/1383)
- Add HTTP CRUD endpoints for lifecycle policies, [PR-1382](https://github.com/reductstore/reductstore/pull/1382)
- Add lifecycle policy environment provisioning and background delete workers with structured lifecycle audit events, [PR-1376](https://github.com/reductstore/reductstore/pull/1376)
- Support object shorthand for unconditional `#ext` pipelines by expanding multi-extension objects into ordered execution steps, while keeping array-based pipeline syntax unchanged, [PR-1367](https://github.com/reductstore/reductstore/pull/1367)
- Support strict extension pipelines in `#ext` directives with ordered step execution and backward compatibility for legacy `"#ext": { ... }` object format, [PR-1351](https://github.com/reductstore/reductstore/pull/1351)
- Add `--version` (`-V`) CLI option to the `reductstore` server binary to print the version and exit successfully from shared launcher code, [PR-1343](https://github.com/reductstore/reductstore/pull/1343)

### Changed

- Update Web Console to v1.15.0, [PR-1447](https://github.com/reductstore/reductstore/pull/1447)
- Extend `LifecycleInfo` with lifecycle `type` and `last_run` timestamp, with `last_run` tracked directly by the lifecycle worker instead of system events, [PR-1442](https://github.com/reductstore/reductstore/pull/1442)
- Clarify README guidance for when ReductStore should and should not be used, [PR-1430](https://github.com/reductstore/reductstore/pull/1430)
- Rename lifecycle policy settings field `older_than` to `older_than`, [PR-1429](https://github.com/reductstore/reductstore/pull/1429)
- Enforce SSDLC-style build/release input pinning by adding a repository Rust toolchain pin (`1.89.0`), lockfile-enforced cargo invocations, digest-pinned Docker base images, and checksum-verified external artifact downloads in CI/build actions, [PR-1400](https://github.com/reductstore/reductstore/pull/1400)
- Pin third-party GitHub Actions to immutable commit SHAs in CI workflows and upgrade `actions/checkout` references to the Node 24-compatible `v6.0.2` commit to address deprecation warnings, [PR-1373](https://github.com/reductstore/reductstore/pull/1373)

### Fixed

- Avoid panics during shutdown cleanup by logging individual shutdown step failures and continuing through storage sync, [PR-1444](https://github.com/reductstore/reductstore/pull/1444)
- Preserve attachment metadata (`entry/$meta`) during lifecycle delete cleanup by enforcing and documenting exclusion of system metadata entries from lifecycle matching, [PR-1395](https://github.com/reductstore/reductstore/pull/1395)
- Fix lifecycle delete worker first-run failure (`422 Start time must be before stop time`) by ensuring delete queries use a valid initial time range even when all records are newer than `older_than`, [PR-1394](https://github.com/reductstore/reductstore/pull/1394)
- Fix runtime default for lifecycle interval by implementing manual Default for LifecycleSettings, [PR-1385](https://github.com/reductstore/reductstore/pull/1385)
- Downgrade `write_batched` log severity for closed writer-channel handoff from error to warning to reduce noisy false-positive error bursts under expected stream abort/backpressure scenarios, [PR-1356](https://github.com/reductstore/reductstore/pull/1356)
- Handle `--version` (`-V`) in `main` before server startup so version output remains clean and exits without initialization side effects, [PR-1365](https://github.com/reductstore/reductstore/pull/1365)

## 1.19.10 - 2026-06-16

### Fixed

- Return `422 Unprocessable Entity` for unsupported nested directive values instead of panicking when parsing queries, [PR-1449](https://github.com/reductstore/reductstore/pull/1449)
- Avoid a historical query panic when a bounded query is exhausted after a block that also contains records beyond the query stop time, [PR-1446](https://github.com/reductstore/reductstore/pull/1446)


## 1.19.9 - 2026-06-12

### Fixed

- Return `422 Unprocessable Entity` for malformed/non-UTF8 write headers instead of panicking, [PR-1432](https://github.com/reductstore/reductstore/pull/1432)

## 1.19.8 - 2026-05-21

### Fixed

- Bad performance when many entries must be synchronized on primary and read-only replicas, [PR-1357](https://github.com/reductstore/reductstore/pull/1387)

## 1.19.7 - 2026-04-27

### Fixed

- Suppress non-actionable file-cache sync warnings when a file disappears during background sync (`NotFound`), [PR-1360](https://github.com/reductstore/reductstore/pull/1360)
- Remove in-flight reader limiting from storage read/query paths (`RS_IO_MAX_READERS_IN_FLIGHT`) while keeping writer in-flight limiting enabled, [PR-1361](https://github.com/reductstore/reductstore/pull/1361)

## 1.19.6 - 2026-04-27

### Changed

- Add optional in-flight IO limits (`RS_IO_MAX_WRITERS_IN_FLIGHT`, `RS_IO_MAX_READERS_IN_FLIGHT`) to bound concurrent storage read/write operations, plus lock-contention and sync-path optimizations in storage/file cache internals, [PR-1357](https://github.com/reductstore/reductstore/pull/1357)

## 1.19.5- 2026-04-21

### Fixed

- Count usage limits per connection to avoid starvation of health checks, [PR-1341](https://github.com/reductstore/reductstore/pull/1341)
- Treat replication HTTP 429 (Too Many Requests) as transient remote-unavailable so throttled batches stay queued for retry instead of being dropped, [PR-1342](https://github.com/reductstore/reductstore/pull/1342)

## 1.19.3 - 2026-04-16

### Fixed

- Treat replication HTTP 503, 504, 502 errors as a transient remote-unavailable error so replication keeps queued transactions buffered, [PR-1337](https://github.com/reductstore/reductstore/pull/1337)

## 1.19.2 - 2026-04-15

### Breaking Changes

- Enforce strict query-link record identity (`record_entry` + `record_timestamp`) in payload/URL, remove index-based link selection, and scope query-link cache by record identity, [PR-1334](https://github.com/reductstore/reductstore/pull/1334)

### Changed

- Generate SPDX SBOMs from `Cargo.lock` metadata (instead of scanning only final binaries), upload SBOM artifacts on every CI run, and continue attaching per-target SBOM files to releases, [PR-1314](https://github.com/reductstore/reductstore/pull/1314)
- Update Web-Console up to v1.14.2, [PR-1335](https://github.com/reductstore/reductstore/pull/1335)

### Fixed

- Return RFC-compliant `Content-Range` headers on partial (`206`) replica query-link responses so MCAP seek/backfill clients can parse byte ranges correctly, [PR-1329](https://github.com/reductstore/reductstore/pull/1329)
- Make multi-entry query aggregation deterministic for records with equal timestamps by adding a stable tie-breaker, [PR-1326](https://github.com/reductstore/reductstore/pull/1326)
- Graceful HTTP shutdown during active writes, split non-blocking compaction from strict shutdown sync, and ensure entry/block metadata sync waits for lock release when required, [PR-1323](https://github.com/reductstore/reductstore/pull/1323)
- Reduce stale block metadata retention under high entry cardinality by introducing a shared global read cache with namespace-scoped invalidation and lock-read optimizations, [PR-1325](https://github.com/reductstore/reductstore/pull/1325)
- Make batch-v2 `/io/{bucket}/read` output deterministic for equal timestamps by ordering entries by name, [PR-1330](https://github.com/reductstore/reductstore/pull/1330)

## 1.19.1 - 2026-04-08

### Changed

- Remove legacy remote backend configuration scaffolding from stable core config and fold the remaining generic backend settings into `GeneralBackendConfig`, [PR-1310](https://github.com/reductstore/reductstore/pull/1310)

## 1.19.0 - 2026-04-08

### Added

- Add token `last_access` to token API responses by resolving latest access time from `$audit` (supports both legacy `token` and `instance/token` audit entry naming) for writable and read-only repositories, [PR-1281](https://github.com/reductstore/reductstore/pull/1281)
- Add token inactivity TTL (`ttl`) and computed `is_expired` flag in token API responses to signal unusable tokens due to inactivity or `expires_at`, [PR-1283](https://github.com/reductstore/reductstore/pull/1283)
- Add trusted client IP extraction (Axum `ConnectInfo` + guarded `Forwarded`/`X-Forwarded-For`) and optional per-token IP allowlist enforcement, plus `client_ip` field in audit events, [PR-1280](https://github.com/reductstore/reductstore/pull/1280)
- Add explicit token rotation endpoint `POST /api/v1/tokens/{token_name}/rotate` that replaces token secret in one call and invalidates the previous value, [PR-1279](https://github.com/reductstore/reductstore/pull/1279)
- Add `message` field to audit payloads and split audit aggregation groups when either `status` or `message` changes, [PR-1277](https://github.com/reductstore/reductstore/pull/1277)
- Replace audit payload `endpoint` with separate `method` and `path` fields for more flexible querying, [PR-1287](https://github.com/reductstore/reductstore/pull/1287)
- Add `RS_INSTANCE_NAME` for audit record attribution with hostname fallback and include `instance` label on `$audit` writes (local and replica-forwarded), [PR-1272](https://github.com/reductstore/reductstore/pull/1272)
- Add manageable audit configuration via `RS_AUDIT_ENABLED` and `RS_AUDIT_QUOTA_SIZE`, plus replica audit remote settings (`RS_AUDIT_REMOTE_VERIFY_SSL`, `RS_AUDIT_REMOTE_CA_PATH`, `RS_AUDIT_REMOTE_TIMEOUT`) in `cfg/audit`, [PR-1271](https://github.com/reductstore/reductstore/pull/1271)
- Add global storage size cap via `RS_ENGINE_MAX_STORAGE_SIZE` (SI units) with write-path enforcement across all buckets, [PR-1263](https://github.com/reductstore/reductstore/pull/1263)
- Add instance-level rate limits `RS_RATE_LIMIT_*` for API requests plus HTTP/Zenoh ingress and egress traffic, [PR-1255](https://github.com/reductstore/reductstore/pull/1255)
- Publish per-target release binary SBOM artifacts and enable Docker image SBOM/provenance attestations in CI, [PR-1254](https://github.com/reductstore/reductstore/pull/1254)
- Add `$gate` query operator for edge-triggered time-window conditions, [PR-1249](https://github.com/reductstore/reductstore/pull/1249)
- Add UTC date-part query operators (`$second`, `$minute`, `$hour`, `$day`, `$month`, `$year`, `$weekday`), [PR-1248](https://github.com/reductstore/reductstore/pull/1248)
- Support `RS_REPLICATION_<ID>_MODE` in provisioning to set replication mode (`enabled|paused|disabled`) declaratively from environment variables, [PR-1243](https://github.com/reductstore/reductstore/pull/1243)
- Support hierarchical entry paths and preserve nested tree recovery, [PR-1185](https://github.com/reductstore/reductstore/pull/1185)
- Store attachments in system `$meta` entries with strategy-based behavior and replication coverage, [PR-1186](https://github.com/reductstore/reductstore/pull/1186)
- Zenoh API for ingestion and query, [PR-1157](https://github.com/reductstore/reductstore/pull/1157)

### Changed

- Build Snap packages from prebuilt release binaries in CI, migrate Snap base to `core24` with `platforms`, and add `env-file-path` Snap config support to load additional runtime settings from a `.env` file, [PR-1302](https://github.com/reductstore/reductstore/pull/1302)
- Update transitive Rust dependencies in `Cargo.lock` (`aws-lc-rs/aws-lc-sys`, `rustls-webpki`, `lz4_flex`) to address current `cargo audit` advisories, [PR-1250](https://github.com/reductstore/reductstore/pull/1250)
- Store token secrets as Argon2 hashes at rest with startup migration for legacy plaintext tokens and token validation caching with mutation-based invalidation, [PR-1273](https://github.com/reductstore/reductstore/pull/1273)
- Move licensing and remote connectors to enterprise-only runtime and align CI pipelines for core-only backend coverage, [PR-1176](https://github.com/reductstore/reductstore/pull/1176)
- Relicense ReductStore Core to Apache-2.0, update Rust source headers and package license files, add `NOTICE`, and refresh README project/license positioning, [PR-1204](https://github.com/reductstore/reductstore/pull/1204)
- Keep Docker runtime non-root when `/data` is auto-created as `root:root` and ensure UID/GID 10001 user metadata is available in the final image, [PR-1178](https://github.com/reductstore/reductstore/pull/1178)
- Use Docker named volumes in CI deployment actions for `/data` to stay compatible with non-root runtime defaults and simplify entrypoint permission checks, [PR-1180](https://github.com/reductstore/reductstore/pull/1180)
- Merge `v1.18.5` release branch into `main` and recover lock file updates, [PR-1191](https://github.com/reductstore/reductstore/pull/1191)
- Update Web Console to v1.14.0-beta.0, [PR-1200](https://github.com/reductstore/reductstore/pull/1200)
- Force flush audit aggregates at 60 seconds under continuous ingestion while preserving short sliding-window coalescing, [PR-1270](https://github.com/reductstore/reductstore/pull/1270)

### Fixed

- Fix token lifecycle: ignore stale audit activity for TTL checks and reject rotation of expired tokens, [PR-1304](https://github.com/reductstore/reductstore/pull/1304)
- Reset `last_access` to current time on token rotation to prevent immediate TTL expiration when the old token was already inactive, [PR-1303](https://github.com/reductstore/reductstore/pull/1303)
- Allow read-only replica audit forwarding to fail over on HTTP 5xx responses (not only connection/timeout errors), and add explicit logs for successful switchovers and forwarding failures, [PR-1301](https://github.com/reductstore/reductstore/pull/1301)
- Trust private/link-local proxy peer addresses (`10/8`, `172.16/12`, `192.168/16`, `169.254/16`, ULA/link-local IPv6) for forwarded client IP resolution so audit `client_ip` records original callers behind ALB/ingress setups, [PR-1296](https://github.com/reductstore/reductstore/pull/1296)
- Keep API request rate limiting active for `/ready` and map startup lock-wait (`503`) to `200` only for `/api/v1/alive` in middleware, avoiding false matches on entry paths ending with `alive`, [PR-1286](https://github.com/reductstore/reductstore/pull/1286)
- Move token API `ip_allowlist` to token-level settings (alongside `ttl` / `expires_at`) instead of nesting it under `permissions`, and update token API responses/tests accordingly, [PR-1284](https://github.com/reductstore/reductstore/pull/1284)
- Default audit logging to enabled when `RS_API_TOKEN` is set, keep it disabled when empty, and allow explicit override via `RS_AUDIT_ENABLED`, [PR-1275](https://github.com/reductstore/reductstore/pull/1275)
- Ignore hidden system/meta entries when computing bucket-level oldest/latest history so reported history matches visible entries, [PR-1274](https://github.com/reductstore/reductstore/pull/1274)
- Avoid read-only replica crashes when `$audit` cannot be loaded and both `RS_PRIMARY_URL` and `RS_SECONDARY_URL` are unset by logging a warning and skipping audit forwarding instead, [PR-1266](https://github.com/reductstore/reductstore/pull/1266)
- Make primary-mode Ctrl-C shutdown lock-file cleanup idempotent by ignoring already-removed lock files and de-duplicating release/drop cleanup, [PR-1247](https://github.com/reductstore/reductstore/pull/1247)
- Override replication mode during reprovisioning only when `RS_REPLICATION_<ID>_MODE` is explicitly set; otherwise keep the current persisted mode, [PR-1245](https://github.com/reductstore/reductstore/pull/1245)
- Accept computed (`@`) labels in v1 batched header parsing so query-extension responses can be consumed without 422 parse errors, [PR-1241](https://github.com/reductstore/reductstore/pull/1241)
- Treat transient read-only replica block descriptor races (missing files and CRC mismatch during sync) as retryable by reloading index and retrying historical queries, [PR-1237](https://github.com/reductstore/reductstore/pull/1237)
- Preserve empty entries after FIFO quota eviction so read-only replicas do not retain undeletable zombie entries, [PR-1236](https://github.com/reductstore/reductstore/pull/1236)
- Require `$$` escaping for conditional-query string literals that start with `$` while preserving `$timestamp` as an operator, [PR-1222](https://github.com/reductstore/reductstore/pull/1222)
- Ignore empty entries when reporting oldest record timestamps in bucket and server info, [PR-1218](https://github.com/reductstore/reductstore/pull/1218)
- Skip replication filters for system `$meta` attachment entries and improve strict filter warnings with entry names; fix the default license print to Apache-2.0, [PR-1217](https://github.com/reductstore/reductstore/pull/1217)
- Reject empty entry path segments earlier to avoid crashes during bucket entry resolution, [PR-1211](https://github.com/reductstore/reductstore/pull/1211)
- Extract extension attachments for wildcard-matched entries and pass per-entry attachment maps to extensions, [PR-1203](https://github.com/reductstore/reductstore/pull/1203)
- Restore `Unknown extension` validation for queries with `ext` when no extensions are loaded, [PR-1192](https://github.com/reductstore/reductstore/pull/1192)
- Fix share links for entries with nested paths by matching multi-segment filenames in links routes, [PR-1202](https://github.com/reductstore/reductstore/pull/1202)

## 1.18.10 - 2026-03-27

### Changed

- Update `Cargo.lock` dependencies on `stable` using Dependabot bumps (`aws-credential-types`, `futures-util`, `quote`, `chrono`) plus `cargo audit` remediations (`aws-lc-rs/aws-lc-sys`, `rustls-webpki`, `quinn-proto`, `time`), [PR-1251](https://github.com/reductstore/reductstore/pull/1251)

## 1.18.9 - 2026-03-20

### Fixed

- Deprovision tokens removed from config while keeping the init token untouched, [PR-1229](https://github.com/reductstore/reductstore/pull/1229)

## 1.18.8 - 2026-03-19

### Fixed

- Persist reprovisioned token updates so read-only replicas receive token changes and keep provisioned token state across reloads, [PR-1221](https://github.com/reductstore/reductstore/pull/1221)
- Prevent split-brain when a secondary sees a foreign lock owner during acquisition and refresh the lock owner token from remote storage before reading it, [PR-1219](https://github.com/reductstore/reductstore/pull/1219)

## 1.18.7 - 2026-03-17

### Breaking Change

Replication destinations now verify TLS certificates by default.
Existing deployments that relied on the previous insecure behavior with self-signed or privately issued certificates will need to either set RS_REPLICATION_CA_PATH to a trusted CA bundle or explicitly set RS_REPLICATION_VERIFY_SSL=false.
This is necessary because the old behavior silently disabled certificate validation for all replication traffic.

### Changed

- Enforce TLS verification for replication by default, add `RS_REPLICATION_VERIFY_SSL` and `RS_REPLICATION_CA_PATH`, and refresh local CA test certificates, [PR-1208](https://github.com/reductstore/reductstore/pull/1208)

## 1.18.6 - 2026-03-09

### Fixed

- Allow S3 remote storage to use the default AWS credential chain and optional session token, [PR-1199](https://github.com/reductstore/reductstore/pull/1199)

## 1.18.5 - 2026-02-25

### Fixed

- Fix batch v2 parsing in `/io/*/update` to preserve per-entry label delta removals and reuse semantics, [PR-1189](https://github.com/reductstore/reductstore/pull/1189)

## 1.18.4 - 2026-02-06

### Fixed

- Stop replication tasks before HTTP shutdown and sync storage after server exit, [PR-1164](https://github.com/reductstore/reductstore/pull/1164)
- Fix write latency spikes when replication is enabled by moving replication notifications out of API write paths, [PR-1165](https://github.com/reductstore/reductstore/pull/1165)

## 1.18.3 - 2026-02-05

### Fixed

- Bump ros-ext release artifact to v0.5.2, [PR-1158](https://github.com/reductstore/reductstore/pull/1158)

## 1.18.2 - 2026-02-04

## Fixed

- Fix ros-ext release artifact and macro deps for the corrected publish, [PR-1156](https://github.com/reductstore/reductstore/pull/1156)

## 1.18.1 - 2026-02-04

### Internal

- v1.18.0 crates were published earlier by mistake, must be corrected to v1.18.1

## 1.18.0 - 2026-02-03

### Added

- Support for Active/Passive deployment, [PR-1028](https://github.com/reductstore/reductstore/pull/1028)
- Implement concurrent read-only access to data, [PR-1034](https://github.com/reductstore/reductstore/pull/1034)
- Cache buckets and entries in .folder file for S3 listing, [PR-1052](https://github.com/reductstore/reductstore/pull/1052)
- `RS_ENGINE_ENABLE_INTEGRITY_CHECKS` option to enable/disable integrity checks, [PR-1060](https://github.com/reductstore/reductstore/pull/1060)
- Implement `DISABLE`,`PAUSE` and `DISABLED` modes for replication tasks, [PR-1065](https://github.com/reductstore/reductstore/pull/1065)
- Implement non-blocking bucket and entry deletion, [PR-1066](https://github.com/reductstore/reductstore/pull/1066)
- `RS_RWLOCK_TIMEOUT` and `RS_RWLOCK_FAILURE_ACTION` to configure lock timeout handling, [PR-1077](https://github.com/reductstore/reductstore/pull/1077)
- Refactor thread pool, [PR-1080](https://github.com/reductstore/reductstore/pull/1080)
- Add multi-entry IO batching, wildcard queries, and record update/remove endpoints, [PR-1095](https://github.com/reductstore/reductstore/pull/1095)
- Option to disable compaction with `RS_ENGINE_COMPACTION_INTERVAL=0`, [PR-1106](https://github.com/reductstore/reductstore/pull/1107)

### Internal

- Refactor CI workflow and use S3 cache for Rust dependencies, [PR-1003](https://github.com/reductstore/reductstore/pull/1003)
- Revert Docker image build caching in Dockerfile and CI action to use the non-cache flow.
- Migrate CI S3 cache configuration for Rust dependencies (region + endpoint scheme), [PR-1094](https://github.com/reductstore/reductstore/pull/1094)
- Add create-pr skill and helper script, [PR-1138](https://github.com/reductstore/reductstore/pull/1138)

### Changed

- Update dependencies (int-enum 1.2, axum-server 0.8, zip 7.0, jsonwebtoken 10.2) and align status conversions, [PR-1079](https://github.com/reductstore/reductstore/pull/1079)
- Replication `is_active` flag now reflects remote bucket availability when paused, [PR-1106](https://github.com/reductstore/reductstore/pull/1106)
- Refactor storage/replication engines to tokio, [PR-1110](https://github.com/reductstore/reductstore/pull/1110)
- Migrate replication engine and remote storage backend on Tokio, [PR-1114](https://github.com/reductstore/reductstore/pull/1114)
- Update components: web-console v1.130, ros-ext v0.5.0-beta.2, select-ext v0.7.0, [PR-1126](https://github.com/reductstore/reductstore/pull/1126)

### Fixed

- Prevent panic in `$each_t` when time goes backwards, [PR-1150](https://github.com/reductstore/reductstore/pull/1150)
- Fix thread pool deadlock in tests when tasks wait for other tasks, [PR-1081](https://github.com/reductstore/reductstore/pull/1081)
- Sync block data before metadata/index during compaction to avoid stale replica reads, [PR-1139](https://github.com/reductstore/reductstore/pull/1139)
- Fix replica crash at the start without write permissions, [PR-1054](https://github.com/reductstore/reductstore/pull/1054)
- Handle encode error in folder keeper, [PR-1055](https://github.com/reductstore/reductstore/pull/1055)
- Fix writing folder cache and read only mode, [PR-1056](https://github.com/reductstore/reductstore/pull/1056)
- Enforce timeouts on async read/write locks to avoid deadlocks, [PR-1070](https://github.com/reductstore/reductstore/pull/1070)
- Avoid error-level log spam when a passive node serves 503 during lock wait, [PR-1071](https://github.com/reductstore/reductstore/pull/1071)
- Keep finished queries alive until TTL to avoid spurious `NotFound` during reads, [PR-1078](https://github.com/reductstore/reductstore/pull/1078)
- Run query tasks on Tokio to avoid exhausting the thread pool and shrink read cache size, [PR-1098](https://github.com/reductstore/reductstore/pull/1098)
- Abort on thread pool worker panic to fail fast on background task crashes, [PR-1098](https://github.com/reductstore/reductstore/pull/1098)
- Prevent query tasks from blocking Tokio workers and surface join failures, [PR-1099](https://github.com/reductstore/reductstore/pull/1099)
- Fix multi-entry read aggregation returning only one entry and hanging shutdown, [PR-1099](https://github.com/reductstore/reductstore/pull/1099)
- Fix entry write task panic and update tests, [PR-1100](https://github.com/reductstore/reductstore/pull/1100)
- Fix deleting non-synced objects in S3 connector, [PR-1113](https://github.com/reductstore/reductstore/pull/1113)
- Fix block cache read access, [PR-1101](https://github.com/reductstore/reductstore/pull/1101)
- Avoid long block write lock during save, [PR-1104](https://github.com/reductstore/reductstore/pull/1104)
- Skip compact when block manager busy, [PR-1105](https://github.com/reductstore/reductstore/pull/1105)
- Preserve provisioned replication mode changes across restarts, [PR-1108](https://github.com/reductstore/reductstore/pull/1108)
- Fix folder map recovery after crash, [PR-1112](https://github.com/reductstore/reductstore/pull/1121)
- Fix server shutdown and race condition in file cache, [PR-1122](https://github.com/reductstore/reductstore/pull/1122)
- Fix minor issues in  multi-entry API [PR-1124](https://github.com/reductstore/reductstore/pull/1124)
- Send 204 Status instead of empty response when querying data, [PR-1125](https://github.com/reductstore/reductstore/pull/1125)
- Prevent race condition between sync and remove operations, [PR-1127](https://github.com/reductstore/reductstore/pull/1127)
- Allow empty batch v2 in parsing, [PR-1134](https://github.com/reductstore/reductstore/pull/1134)
- Remove entries and buckets in the background and per block, [PR-1135](https://github.com/reductstore/reductstore/pull/1135)
- Sync invalidated file descriptor synchronously, [PR-1136](https://github.com/reductstore/reductstore/pull/1136)
- Long lock of block manager during entry removal, [PR-1137](https://github.com/reductstore/reductstore/pull/1137)
- Invalidate local cache files during reload to avoid stale reads in read-only replicas, [PR-1138](https://github.com/reductstore/reductstore/pull/1138)

## 1.17.10 - 2026-01-28

### Fixed

- Reduce the number of cached open descriptors to 512, [PR-1141](https://github.com/reductstore/reductstore/pull/1141)

## 1.17.9 - 2025-01-16

### Fixed

- Crash on Ubuntu-22.04, [PR-1120](https://github.com/reductstore/reductstore/pull/1120)


## 1.17.8 - 2025-12-15

### Changed

- Speed up label updates, [PR-1063](https://github.com/reductstore/reductstore/pull/1063)

## 1.17.7 - 2025-12-12

### Fixed

- Fix deadlock in storage engine, using RwLock with timeout, [PR-1059](https://github.com/reductstore/reductstore/pull/1059)

## 1.17.6 - 2025-12-03

### Fixed

- Start replications after HTTP server is ready, [PR-1050](https://github.com/reductstore/reductstore/pull/1050)

## 1.17.5 - 2025-12-02

### Fixed

- Prevent eviction of cached files with weak refs during writes, [PR-1047](https://github.com/reductstore/reductstore/pull/1047)
- Replication log corruption on shutdown, [PR-1049](https://github.com/reductstore/reductstore/pull/1049)

## 1.17.4 - 2025-11-19

### Fixed

- Fix writing batch v2, [PR-1033](https://github.com/reductstore/reductstore/pull/1033)

## 1.17.3 - 2025-11-17

### Added

- Add base url to create query link parameters, [PR-1031](https://github.com/reductstore/reductstore/pull/1031)

### Fixed

- Web Console v1.12.1 with fixed shareable link generation, [PR-1032](https://github.com/reductstore/reductstore/pull/1032)

## [1.17.2] - 2025-11-11

### Fixed

- Crash with relative data path, [PR-1025](https://github.com/reductstore/reductstore/pull/1025)
- Broken binaries, [PR-1026](https://github.com/reductstore/reductstore/pull/1026)
- Fix possible deadlock in replication task, [PR-1027](https://github.com/reductstore/reductstore/pull/1027)

## [1.17.1] - 2025-10-23

### Fixed

- Fix writing batch with empty records¸ [PR-1005](https://github.com/reductstore/reductstore/pull/1005)

## [1.17.0] - 2025-10-20

### Added

- Integrate S3 Storage Backend, [PR-919](https://github.com/reductstore/reductstore/pull/919)
- `GET /api/v1/alive` endpoint, [PR-926](https://github.com/reductstore/reductstore/pull/926)
- `#ext` directive to interact with extensions in conditional query, [PR-932](https://github.com/reductstore/reductstore/pull/932)
- Implement Query Link API, [PR-938](https://github.com/reductstore/reductstore/pull/938)
- Support for range requests in query link, [PR-944](https://github.com/reductstore/reductstore/pull/944)
- IO directives to control batching parameters in conditional query and replication tasks, [PR-958](https://github.com/reductstore/reductstore/pull/958)
- `RS_REMOTE_SYNC_INTERVAL` configuration parameter, [PR-961](https://github.com/reductstore/reductstore/pull/961)
- Lock file to prevent concurrent access to the same data, [PR-969](https://github.com/reductstore/reductstore/pull/969)
- Default storage class for S3 backend, [PR-990](https://github.com/reductstore/reductstore/pull/990)
- Support for Content-Disposition header, [PR-1000](https://github.com/reductstore/reductstore/pull/1000)

### Changed

- Update extensions for Rust 1.89: ros-ext v0.3.0, select v0.5.0, [PR-921](https://github.com/reductstore/reductstore/pull/921)
- Update ros-ext up to v0.3.1 with fixed JPEG convertion, [PR-927](https://github.com/reductstore/reductstore/pull/927)
- Expiry date of query link is mandatory and timestamp , [PR-939](https://github.com/reductstore/reductstore/pull/939)
- Add filename to query link endpoints, [PR-940](https://github.com/reductstore/reductstore/pull/940)
- Optimize integrity check at storage start, [PR-986](https://github.com/reductstore/reductstore/pull/986)
- Stop listing entry directory twice at storage start, [PR-988](https://github.com/reductstore/reductstore/pull/988)
- Update extensions: ros-ext v0.4.0, select v0.6.0, [PR-1001](https://github.com/reductstore/reductstore/pull/1001)
- Update Web Console up to v1.12.0, [PR-1002](https://github.com/reductstore/reductstore/pull/1002)

### Fixed

- Add CA certificates to Docker image for AWS S3 access, [PR-924](https://github.com/reductstore/reductstore/pull/924)
- Fix path for token repository when cache used, [PR-925](https://github.com/reductstore/reductstore/pull/925)
- Prevent storage from crashing if block from WAL doesn't exist, [PR-954](https://github.com/reductstore/reductstore/pull/954)
- Clear bucket settings before saving them, [PR-957](https://github.com/reductstore/reductstore/pull/957)
- Fix reusing token in ReplicationSettings, [PR-962](https://github.com/reductstore/reductstore/pull/962)
- Fix empty batch workaround, [PR-963](https://github.com/reductstore/reductstore/pull/963)
- Alive must return 200 even if storage locked, [PR-970](https://github.com/reductstore/reductstore/pull/970)
- Parsing of empty read\write token permissions, [PR-983](https://github.com/reductstore/reductstore/pull/983)
- Fix removing records for S3 backend, [PR-984](https://github.com/reductstore/reductstore/pull/984)
- Fix error message during acquiring lock file, [PR-985](https://github.com/reductstore/reductstore/pull/985)
- Ignore size of body when batch only metadata, [PR-993](https://github.com/reductstore/reductstore/pull/993)

### Internal

- Disable code optimization for pull request builds, [PR-941](https://github.com/reductstore/reductstore/pull/941)

## [1.16.3] - 2025-08-22

### Fixed

- Fix double synchronization of transaction log + integrity checks, [PR-912](https://github.com/reductstore/reductstore/pull/912)

## [1.16.2] - 2025-08-22

### Fixed

- Prevent data lost of unsynchronized files in case of power failure for unfinished blocks, [PR-909](https://github.com/reductstore/reductstore/pull/909)

### Security

- CVE-2025-55159: Update slab up to 0.4.11, [PR-911](https://github.com/reductstore/reductstore/pull/911)

## [1.16.1] - 2025-08-09

### Fixed

- Fix directive parsing and order of operators in conditional query, [PR-899](https://github.com/reductstore/reductstore/pull/899)

### Changed

- Update Web Console up to v1.11.2, [PR-900](https://github.com/reductstore/reductstore/pull/900)
- Crash if bucket is unrecoverable, [PR-949](https://github.com/reductstore/reductstore/pull/949)

## [1.16.0] - 2025-07-31

### Added

- Pass server information to extensions, [PR-816](https://github.com/reductstore/reductstore/pull/816)
- Integrate ReductSelect v0.1.0, [PR-821](https://github.com/reductstore/reductstore/pull/821)
- Integrate ReductRos v0.1.0, [PR-856](https://github.com/reductstore/reductstore/pull/856)
- Filter buckets by read permission in server information, [PR-849](https://github.com/reductstore/reductstore/pull/849)
- Support for duration literals, [PR-864](https://github.com/reductstore/reductstore/pull/864)
- Support for `#ctx_before` and `#ctx_after` directives, [PR-866](https://github.com/reductstore/reductstore/pull/866)
- Support for wildcards in write/read token permissions, [PR-877](https://github.com/reductstore/reductstore/pull/877)
- Check format of read/write token permissions, [PR-881](https://github.com/reductstore/reductstore/pull/881)
- Add support for selecting specific labels via the `#select_labels` directive, [PR-888](https://github.com/reductstore/reductstore/pull/888)

### Changed

- Add "@" prefix to computed labels, [PR-815](https://github.com/reductstore/reductstore/pull/815)
- Refactor Extension API for multi-line CSV processing, ReductSelect v0.2.0, [PR-823](https://github.com/reductstore/reductstore/pull/823)
- Run all operands after a compute-staged one on the compute stage, [PR-835](https://github.com/reductstore/reductstore/pull/835)
- Replace auto-staging for extension filtering with when condition in ext parameter, [PR-838](https://github.com/reductstore/reductstore/pull/838)
- Update ReductSelect up to v0.3.0, with CSV headers and data buffering, [PR-850](https://github.com/reductstore/reductstore/pull/850)
- Update ReductROS up to v0.2.0 with binary data encoding, [PR-882](https://github.com/reductstore/reductstore/pull/882)
- Update WebConsole up to v1.11.0 with many improvements, [PR-883](https://github.com/reductstore/reductstore/pull/883)
- Update ReductSelect up to v0.4.0, [PR-889](https://github.com/reductstore/reductstore/pull/889)
- Update Web Console up to v1.11.1 and ReductSelect up to 0.4.1, [PR-890](https://github.com/reductstore/reductstore/pull/890)

### Fixed

- Fix hanging query request if no extension registered, [PR-830](https://github.com/reductstore/reductstore/pull/830)
- Fix `$limit` operator in extension context, [PR-848](https://github.com/reductstore/reductstore/pull/848)
- Fix query finalization in ExtRepository, [PR-891](https://github.com/reductstore/reductstore/pull/891)

### Removed

- `x-reduct-last` header from query response, [PR-876](https://github.com/reductstore/reductstore/pull/876)

## [1.15.6] - 2025-06-25

### Fixed

- Fix replication of update transaction to empty bucket, [PR-867](https://github.com/reductstore/reductstore/pull/867)

## [1.15.5] - 2025-06-10

### Fixed

- Fix crash if RS_API_PATH has wrong format, [PR-846](https://github.com/reductstore/reductstore/pull/846)

### Changed

- Update Web Console up to 1.10.2, [PR-847](https://github.com/reductstore/reductstore/pull/847)

## [1.15.4] - 2025-05-28

### Fixed

- Update yanked zip dependency to 4.0.0, [PR-837](https://github.com/reductstore/reductstore/pull/837)

## [1.15.3] - 2025-05-26

### Fixed

- Fix lock of write channel for small chunks, [PR-834](https://github.com/reductstore/reductstore/pull/834)

## [1.15.2] - 2025-05-21

### Changed

- Update Web Console up to v1.10.1, [PR-828](https://github.com/reductstore/reductstore/pull/828)

### Fixed

- Rebuild block index if orphan block descriptor find, [PR-829](https://github.com/reductstore/reductstore/pull/829)

## [1.15.1] - 2025-05-15

### Fixed

- Fix replication of record updates, [PR-822](https://github.com/reductstore/reductstore/pull/822)

## [1.15.0] - 2025-05-07

### Added

- Python client benchmarks in CI, [PR-764](https://github.com/reductstore/reductstore/pull/764)
- RS-629: Extension API v0.1 and core implementation, [PR-762](https://github.com/reductstore/reductstore/pull/762)
- RS-622: Improve Extension API, [PR-779](https://github.com/reductstore/reductstore/pull/779)
- RS-652: `$exists\$has` operator checks multiple labels, [PR-786](https://github.com/reductstore/reductstore/pull/786)
- RS-643: Implement `$each_n` operator, [PR-788](https://github.com/reductstore/reductstore/pull/788)
- RS-644: Implement `$each_t` operator, [PR-792](https://github.com/reductstore/reductstore/pull/792)
- RS-672: Implement `$limit` operator, [PR-793](https://github.com/reductstore/reductstore/pull/793)
- RS-645: Implement `$timestamp` operator, [PR-798](https://github.com/reductstore/reductstore/pull/798)
- RS-646: Enable logging in extensions, [PR-646](https://github.com/reductstore/reductstore/pull/794)

### Changed

- Minimum Rust version to 1.85
- RS-633: Link runtime libraries statically, [PR-761](https://github.com/reductstore/reductstore/pull/761)
- RS-628: Return error if extension not found in query, [PR-780](https://github.com/reductstore/reductstore/pull/780)
- Timout for IO operation 5s, [PR-804](https://github.com/reductstore/reductstore/pull/804)
- Update Web Console up to v1.10, [PR-809](https://github.com/reductstore/reductstore/pull/809)

### Fixed

- RS-660: Fix deadlocks using `current_thread` runtime, [PR-781](https://github.com/reductstore/reductstore/pull/781)
- RS-689: Fix WAL recovery when a block wasn't saved in block index, [PR-785](https://github.com/reductstore/reductstore/pull/785)
- Fix replication recovery from broken record, [PR-795](https://github.com/reductstore/reductstore/pull/795)
- Fix deadlock in replication task, [PR-796](https://github.com/reductstore/reductstore/pull/796)
- Remove broken transaction log through file cache, [PR-799](https://github.com/reductstore/reductstore/pull/799)
- Channel timeout for read operation to prevent hanging readers, [PR-804](https://github.com/reductstore/reductstore/pull/804)

### Internal

- RS-647: Build binaries for Linux and Macos ARM64, [PR-647](https://github.com/reductstore/reductstore/pull/782)

## [1.4.8] - 2025-05-02

### Fixed

- Update Web Console up to 1.9.2 with start/stop query fix, [PR-805](https://github.com/reductstore/reductstore/pull/805)

## [1.4.7] - 2025-04-24

### Fixed

- Ignore the `Content-Length` header when updating labels, [PR-800](https://github.com/reductstore/reductstore/pull/800)

## [1.4.6] - 2025-04-17

### Fixed

- RS-692: Fix removal of replication task after update with invalid configuration, [PR-790](https://github.com/reductstore/reductstore/pull/790)
- RS-669: Fix JSON format in error messages with quotes, [PR-791](https://github.com/reductstore/reductstore/pull/791)

## [1.14.5] - 2025-04-03

### Fixed

- RS-659: Fix replication timeout for large records, [PR-774](https://github.com/reductstore/reductstore/pull/774)
- Fix double sync of block descriptor for a new block, [PR-775](https://github.com/reductstore/reductstore/pull/775)
- Update Web Console up to 1.9.1, [PR-776](https://github.com/reductstore/reductstore/pull/776)

## [1.14.4] - 2025-03-28

### Fixed

- RS-656: Fix replication lock during API HTTP iteration and batching issues, [PR-771](https://github.com/reductstore/reductstore/pull/771)

## [1.14.3] - 2025-03-10

### Fixed

- Fix hanging read query and its channel timeout, [PR-750](https://github.com/reductstore/reductstore/pull/750)

## [1.14.2] - 2025-02-27

### Fixed

- Minimum Rust version to 1.81

## [1.14.1] - 2025-02-27

### Fixed`

- Remove non-existing block from block index, [PR-744](https://github.com/reductstore/reductstore/pull/744)

## [1.14.0] - 2025-02-25

### Added

- RS-550: Support for when condition on replication task, [PR-687](https://github.com/reductstore/reductstore/pull/687)
- RS-531: Arithmetical operators in conditional query, [PR-696](https://github.com/reductstore/reductstore/pull/696)
- RS-530: String operators in conditional query, [PR-705](https://github.com/reductstore/reductstore/pull/705)
- RS-549: `$in/$nin` logical operators in conditional query, [PR-722](https://github.com/reductstore/reductstore/pull/722)
- RS-597: Configuration parameters for batch and HTTP limits, [PR-725](https://github.com/reductstore/reductstore/pull/725)
- RS-243: Configuration parameters for replication timeout and transaction log size, [PR-735](https://github.com/reductstore/reductstore/pull/735)

### Changed

- RS-598: Optimize write operation for small records, [PR-723](https://github.com/reductstore/reductstore/pull/723)
- RS-608: Bump rand to 0.9 and fix compatibility issues, [PR-736](https://github.com/reductstore/reductstore/pull/736)
- Update Web Console up to v1.9.0, [PR-743](https://github.com/reductstore/reductstore/pull/743)

### Fixed

- Fix deadlock in write operation for small records, [PR-724](https://github.com/reductstore/reductstore/pull/724)
- RS-609: Restart replication thread when task settings are updated, [PR-737](https://github.com/reductstore/reductstore/pull/737)

## [1.13.5] - 2025-02-05

### Fixed

- RS-585: Fix performance regression for querying records, [PR-721](https://github.com/reductstore/reductstore/pull/721)

## [1.13.4] - 2025-01-27

### Fixed

- RS-583: Close file descriptors before removing a folder, [PR-714](https://github.com/reductstore/reductstore/pull/714)

## [1.13.3] - 2025-01-21

### Fixed

- RS-555: Close WAL file before removal it from disk, [PR-706](https://github.com/reductstore/reductstore/pull/706)
- RS-583: Remove contents of folder before remove it, [PR-711](https://github.com/reductstore/reductstore/pull/711)

## [1.13.2] - 2025-01-15

### Fixed

- RS-577: Fix parsing of nested conditions, [PR-704](https://github.com/reductstore/reductstore/pull/704)

## [1.13.1] - 2024-12-16

### Changed

- Update Web Console up to v1.8.1 with HARD quota

## [1.13.0] - 2024-12-04

### Added

- RS-439: Snap hooks for new configuration parameters, [PR-628](https://github.com/reductstore/reductstore/pull/628)
- RS-415: Check to prevent replication to the same bucket, [PR-629](https://github.com/reductstore/reductstore/pull/629)
- RS-527: POST /:bucket/:entry/q endpoint to query with JSON request, [PR-635](https://github.com/reductstore/reductstore/pull/635)
- RS-528: Conditional query engine, [PR-640](https://github.com/reductstore/reductstore/pull/640)
- RS-524: Check naming convention before creating or renaming entry, [PR-650](https://github.com/reductstore/reductstore/pull/650)
- RS-545: Implement logical operators in conditional query, [PR-656](https://github.com/reductstore/reductstore/pull/656)
- RS-529: Implement comparison operators in conditional query, [PR-662](https://github.com/reductstore/reductstore/pull/662)
- RS-538: Add strict mode for conditional query, [PR-663](https://github.com/reductstore/reductstore/pull/663)

### Changed

- Update Web Console up to v1.8.0, [PR-655](https://github.com/reductstore/reductstore/pull/655)

### Fixed

- RS-544: Fix keeping quota error, [PR-654](https://github.com/reductstore/reductstore/pull/654)
- Fix replication crash if bucket is removed, [PR-664](https://github.com/reductstore/reductstore/pull/664)
- Fix order of condition operands in object syntax, [PR-670](https://github.com/reductstore/reductstore/pull/670)

### Internal

- Fix CI actions after Ubuntu update, [PR-604](https://github.com/reductstore/reductstore/pull/604)
- RS-536: Update README.md, [PR-649](https://github.com/reductstore/reductstore/pull/649)
- RS-193: Cross-compilation in CI/CD, [PR-651](https://github.com/reductstore/reductstore/pull/651)

## [1.12.4] - 2024-11-20

### Fixed

- RS-539: Fix transaction log file descriptor, [PR-643](https://github.com/reductstore/reductstore/pull/643)
- RS-540: Fix synchronization of a new block, [PR-652](https://github.com/reductstore/reductstore/pull/652)

## [1.12.3] - 2024-10-26

### Fixed

- RS-519: Check bucket name convention when renaming bucket, [PR-616](https://github.com/reductstore/reductstore/pull/616)
- RS-520: Check if bucket provisioned before renaming it, [PR-617](https://github.com/reductstore/reductstore/pull/617)
- RS-521: Sync bucket and entry before renaming them, [PR-521](https://github.com/reductstore/reductstore/pull/618)
- RS-525: Recovering from empty block index, [PR-620](https://github.com/reductstore/reductstore/pull/620)
- RS-523: Fix EOF error when writing and removing data in parallel, [PR-621](https://github.com/reductstore/reductstore/pull/621)

## [1.12.2] - 2024-10-21

### Fixed

- Bad file descriptor error in replication log, [PR-606](https://github.com/reductstore/reductstore/pull/606)
- Deadlock in graceful stop, [PR-607](https://github.com/reductstore/reductstore/pull/607)

## [1.12.1] - 2024-10-17

### Fixed

- Crash when querying removed entry, [PR-605](https://github.com/reductstore/reductstore/pull/605)

## [1.12.0] - 2024-10-04

### Added

- RS-418: Remove record API, [PR-560](https://github.com/reductstore/reductstore/pull/560)
- RS-389: Hard bucket quota, [PR-570](https://github.com/reductstore/reductstore/pull/570)
- RS-413: Block CRC to block index for integrity check, [PR-584](https://github.com/reductstore/reductstore/pull/584)
- RS-454: Check at least one query param to delete records, [PR-595](https://github.com/reductstore/reductstore/pull/595)
- RS-388: Rename entry API, [PR-596](https://github.com/reductstore/reductstore/pull/596)
- RS-419: Rename bucket API, [PR-597](https://github.com/reductstore/reductstore/pull/597)

### Changed

- RS-411: Refactor FileCache, [PR-551](https://github.com/reductstore/reductstore/pull/551)
- RS-412: Refactor BlockCache, [PR-556](https://github.com/reductstore/reductstore/pull/556)
- RS-380: Send uncompleted batch when query is timed out, [PR-558](https://github.com/reductstore/reductstore/pull/558)
- RS-422: Batch update records per block, [PR-559](https://github.com/reductstore/reductstore/pull/559)
- RS-448: Refactor multithreading in storage engine, [PR-573](https://github.com/reductstore/reductstore/pull/573)

### Fixed

- RS-446: Storage engine hanging during replication, [PR-564](https://github.com/reductstore/reductstore/pull/564)
- RS-468: Name of invalid batch header, [PR-586](https://github.com/reductstore/reductstore/pull/586)
- Server shutdown, [PR-557](https://github.com/reductstore/reductstore/pull/557)
- Internal 500 error after removing bucket or entry, [PR-565](https://github.com/reductstore/reductstore/pull/565)
- RS-479: Channel synchronization during write operation in HTTP API, [PR-594](https://github.com/reductstore/reductstore/pull/594)
- Deadlock in continuous query, [PR-598](https://github.com/reductstore/reductstore/pull/598)

### Security

- Bump quinn-proto from 0.11.6 to 0.11.8, [PR-577](https://github.com/reductstore/reductstore/pull/577)

### Internal

- Setup unit tests for main functions, [PR-552](https://github.com/reductstore/reductstore/pull/552)

## [1.11.2] - 2024-09-23

### Fixed

- RS-470: Fix WAL overwrite due to infrequent writing, [PR-576](https://github.com/reductstore/reductstore/pull/576)

## [1.11.1] - 2024-08-23

### Fixed

- RS-429: Fix check for existing late record, [PR-549](https://github.com/reductstore/reductstore/pull/549)
- Fix truncating of a recovered block from WAL, [PR-550](https://github.com/reductstore/reductstore/pull/550)

## [1.11.0] - 2024-08-19

### Added

- RS-31: Change labels via HTTP API, [PR-517](https://github.com/reductstore/reductstore/pull/517)
- RS-385: Add support for CORS configuration, [PR-523](https://github.com/reductstore/reductstore/pull/523)
- Buffers and timeouts for IO operations, [PR-524](https://github.com/reductstore/reductstore/pull/524)
- RS-394: Expose headers in CORS policy, [PR-530](https://github.com/reductstore/reductstore/pull/530)
- RS-359: Block index file and WAL, [PR-533](https://github.com/reductstore/reductstore/pull/533)

### Changed

- RS-333: Transfer the project to ReductSoftware UG, [PR-488](https://github.com/reductstore/reductstore/pull/488)
- Web Console v1.7.0

### Fixed

- RS-364: Mask replication token in logs, [PR-531](https://github.com/reductstore/reductstore/pull/531)
- URL without slash at the end for dest server of replication task, [PR-540](https://github.com/reductstore/reductstore/pull/540)

### Internal

- RS-232: Add replication test to CI, [PR-511](https://github.com/reductstore/reductstore/pull/511)
- RS-274: Add test coverage in CI, [PR-532](https://github.com/reductstore/reductstore/pull/532)

## [1.10.1] - 2024-07-15

### Fixed

- RS-366: Replication of a record larger than max. batch size, [PR-508](https://github.com/reductstore/reductstore/pull/508)

### Internal

- RS-231: Add migration test to CI, [PR-506](https://github.com/reductstore/reductstore/pull/506)

## [1.10.0] - 2024-06-11

### Added

- RS-261: support downsampling parameters `each_n` and `each_s` query
  options, [PR-465](https://github.com/reductstore/reductstore/pull/465)
- RS-311: support downsampling parameters `each_n` and `each_s` in replication
  tasks, [PR-480](https://github.com/reductstore/reductstore/pull/480)

### Removed

- RS-213: `reduct-cli` and dependency from `reduct-rs`, [PR-426](https://github.com/reductstore/reductstore/pull/426)
- Checking "stop before start" in query endpoint, [PR-466](https://github.com/reductstore/reductstore/pull/466)

### Security

- Bump `rustls` from 0.21.10 to 0.21.12, [PR-432](https://github.com/reductstore/reductstore/pull/432)

### Changed

- RS-262: Reduce number of open/close file operations, [PR-453](https://github.com/reductstore/reductstore/pull/453)
- RS-88: Batch records before replicating them, [PR-478](https://github.com/reductstore/reductstore/pull/478)
- Update web console up to 1.6.1, [PR-484](https://github.com/reductstore/reductstore/pull/484)

### Fixed

- Fix removing invalid blocks at start, [PR-454](https://github.com/reductstore/reductstore/pull/454)
- RS-300: mark initial token as provisioned, [PR-479](https://github.com/reductstore/reductstore/pull/479)

## [1.9.5] - 2024-04-08

### Fixed

- RS-241: Fix replication and transaction log
  initialization, [PR-431](https://github.com/reductstore/reductstore/pull/431)

### Changed

- RS-239: Override errored records if they have the same
  size, [PR-428](https://github.com/reductstore/reductstore/pull/428)

### Security

- Vulnerable to degradation of service with CONTINUATION
  Flood, [PR-430](https://github.com/reductstore/reductstore/pull/430)

## [1.9.4] - 2024-03-29

### Fixed

- RS-233: fix wrong order of timestamps in batched write
  request, [PR-421](https://github.com/reductstore/reductstore/pull/421)

## [1.9.3] - 2024-03-16

### Fixed

- RS-221: fix body draining in write a record and batch
  edpoints, [PR-418](https://github.com/reductstore/reductstore/pull/418)

## [1.9.2] - 2024-03-15

### Fixed

- RS-218: fix block migration, [PR-416](https://github.com/reductstore/reductstore/pull/416)

## [1.9.1] - 2024-03-09

### Fixed

- Fix build on ARM32, [PR-411](https://github.com/reductstore/reductstore/pull/411)

## [1.9.0] - 2024-03-08

### Added

- RS-156: Support for commercial license, [PR-400](https://github.com/reductstore/reductstore/pull/400)
- RS-187: Speed up startup time, [PR-402](https://github.com/reductstore/reductstore/pull/403/)

### Changed

- reduct-rs: Move `reduct-rs` to separated repository, [PR-395](https://github.com/reductstore/reductstore/pull/395)
- RS-95: Update `axum` up to 0.7, [PR-401](https://github.com/reductstore/reductstore/pull/401)
- Update Web Console to v1.5.0, [PR-406](https://github.com/reductstore/reductstore/pull/406)
- RS-198: improve error message for expired query id, [PR-408](https://github.com/reductstore/reductstore/pull/408)

### Fixed

- RS-195: check path and query before unwrap them in
  middleware, [PR-407](https://github.com/reductstore/reductstore/pull/407)

### Security

- Bump mio from 0.8.10 to 0.8.11, [PR-409](https://github.com/reductstore/reductstore/pull/409)

## [1.8.2] - 2024-02-10

### Fixed

- RS-162: Fix locked block by read/write operation, [PR-398](https://github.com/reductstore/reductstore/pull/398)
- RS-155: Wait for incomplete records during replication, [PR-399](https://github.com/reductstore/reductstore/pull/399)

## [1.8.1] - 2024-01-28

### Fixed

- Stuck last replication error, [PR-393](https://github.com/reductstore/reductstore/pull/393)

## [1.8.0] - 2024-01-24

### Added

- reductstore: Cargo feature `web-console` to build without Web
  Console, [PR-365](https://github.com/reductstore/reductstore/pull/365)
- reductstore: Web Console v1.4.0
- reduct-cli: `bucket` command to manage buckets, [PR-367](https://github.com/reductstore/reductstore/pull/367)
- reductstore: Data replication, [PR-377](https://github.com/reductstore/reductstore/pull/377)
- reductstore: CRUD API and diagnostics for replication, [PR-380](https://github.com/reductstore/reductstore/pull/380)
- reduct-rs: Implement replication API, [PR-391](https://github.com/reductstore/reductstore/pull/391)

### Fixed

- reductstore: Stop downloading Web Console at docs.rs
  build, [PR-366](https://github.com/reductstore/reductstore/pull/366)
- reductstore: Sync write tasks with HTTP API to avoid unfinished
  records, [PR-374](https://github.com/reductstore/reductstore/pull/374)
- reductstore: Re-create a transaction log of replication if it is
  broken, [PR-379](https://github.com/reductstore/reductstore/pull/379)
- reductstore: Status for unfinished records, [PR-381](https://github.com/reductstore/reductstore/pull/381)
- reductstore: Discard replication for any storage errors, [PR-382](https://github.com/reductstore/reductstore/pull/382)
- reductstore: CPU consumption for replication, [PR-383](https://github.com/reductstore/reductstore/pull/383)
- reductstore: GET /api/v1/replications/:replication_name empty
  diagnostics, [PR-384](https://github.com/reductstore/reductstore/pull/384)
- reductstore: Error counting in replication diagnostics, [PR-385](https://github.com/reductstore/reductstore/pull/385)
- reductstore: Discard transaction from replication log if remote bucket is
  available, [PR-386](https://github.com/reductstore/reductstore/pull/386)
- reductstore: Use only HTTP1 for replication engine, [PR-388](https://github.com/reductstore/reductstore/pull/388)
- reductstore: Mask access token for remote instance in
  replication, [PR-390](https://github.com/reductstore/reductstore/pull/390)

### Changed

- reductstore: Refactor read and write operation with tokio
  channels, [PR-370](https://github.com/reductstore/reductstore/pull/370)
- docs: update link to new website, [PR-375](https://github.com/reductstore/reductstore/pull/375)
- reductstore: Update Web Console to v1.4.1, [PR-389](https://github.com/reductstore/reductstore/pull/389)

### Removed

- docs: remove /docs with GitBook docs, [PR-376](https://github.com/reductstore/reductstore/pull/376)

## [1.7.3] - 2023-11-08

### Fixed

- reductstore: Fix entry size calculation, [PR-373](https://github.com/reductstore/reductstore/pull/373)

## [1.7.2] - 2023-11-01

### Fixed

- reduct-rs: Fix query URL in ReductClient, [PR-372](https://github.com/reductstore/reductstore/pull/372)

## [1.7.1] - 2023-10-29

### Fixed

- reductstore: Wrong size calculation if a block could not be
  removed, [PR-371](https://github.com/reductstore/reductstore/pull/371)

## [1.7.0] - 2023-10-06

### Added

- reduct-cli: `alias` and `server` commands, [PR-343](https://github.com/reductstore/reductstore/pull/343)
-

reduct-rs: `ReductClient.url`, `ReductClient.token`, `ReductCientBuilder.try_build` [PR-350](https://github.com/reductstore/reductstore/pull/350)

- reductstore: `healthcheck` to buildx.Dockerfile, [PR-350](https://github.com/reductstore/reductstore/pull/350)
- reductstore: provisioning with environment variables, [PR-352](https://github.com/reductstore/reductstore/pull/352)
- reductstore,reduct-rs: batched write API, [PR-355](https://github.com/reductstore/reductstore/pull/355)

### Changed

- reductstore: Update dependencies, min. rust v1.67.0, [PR-341](https://github.com/reductstore/reductstore/pull/341)
- reductstore: Use Web Console v1.3.0, [PR-345](https://github.com/reductstore/reductstore/pull/342)
- reductstore: Move some Python API tests in Rust part, [PR-351](https://github.com/reductstore/reductstore/pull/351)
- reduct-base: Rename `HttpError` -> `ReductError`, [PR-350](https://github.com/reductstore/reductstore/pull/350)
- docs: update Getting Started, [PR-358](https://github.com/reductstore/reductstore/pull/358)

### Fixed

- reduct-rs: Normalize instance URL
  in `ClientBuilder.url`, [PR-343](https://github.com/reductstore/reductstore/pull/343)

## [1.6.2] - 2023-09-20

### Fixed

- reductstore: Panic for a bad time interval
  in `GET /b/:bucket/:entry/q`, [PR-357](https://github.com/reductstore/reductstore/pull/357)

## [1.6.1] - 2023-08-28

### Fixed

- reductstore: README and LICENSE in reductstore crate, [PR-347](https://github.com/reductstore/reductstore/pull/347)

### Security

- reductstore: Update `rustls` with
  patched `rustls-webpki`, [PR-349](https://github.com/reductstore/reductstore/pull/349)

## [1.6.0] - 2023-08-14

### Added

- reductstore: Build docker image for ARM32 platform, [PR-328](https://github.com/reductstore/reductstore/pull/328)
- reductstore,reduct-rs: Removing entries from bucket, [PR-334](https://github.com/reductstore/reductstore/pull/334)
- reductstore,reduct-rs: Limit parameter in query request, [PR-335](https://github.com/reductstore/reductstore/pull/335)
- reduct-rs: Server API for Client SDK, [PR-321](https://github.com/reductstore/reductstore/pull/321)
- reduct-rs: Token API for Client SDK, [PR-322](https://github.com/reductstore/reductstore/pull/322)
- reduct-rs: Bucket API for Client SDK, [PR-323](https://github.com/reductstore/reductstore/pull/323)
- reduct-rs: Entry API for Client SDK, [PR-326](https://github.com/reductstore/reductstore/pull/326)
- reduct-rs: Examples and docs, [PR-333](https://github.com/reductstore/reductstore/pull/333)

### Changed

- reductstore: Refactor `http_frontend` module, [PR-306](https://github.com/reductstore/reductstore/pull/306)
- reductstore: Cache last block to reduce read operations, [PR-318](https://github.com/reductstore/reductstore/pull/318)
- reductstore: Grained HTTP components, [PR-319](https://github.com/reductstore/reductstore/pull/319)
- reductstore: Default maximum records in block 256, [PR-320](https://github.com/reductstore/reductstore/pull/320)
- reductstore: BUSL-1.1 license, [PR-337](https://github.com/reductstore/reductstore/pull/337)
- reductstore: Update README.md, [PR-338](https://github.com/reductstore/reductstore/pull/338)
- all: Organize workspaces, [PR-310](https://github.com/reductstore/reductstore/pull/310)

### Removed

- reductstore: `native-tls` dependency (only `rustls`), [PR-315](https://github.com/reductstore/reductstore/pull/315)

### Fixed

- reductstore: Partial bucket settings, [PR-325](https://github.com/reductstore/reductstore/pull/325)

## [1.5.1] - 2023-07-17

### Fixed

- Handle empty or broken block descriptor, [PR-317](https://github.com/reductstore/reductstore/pull/317)

## [1.5.0] - 2023-06-30

### Added

- `x-reduct-api` header to get quick version number in Major.Minor
  format, [PR-291](https://github.com/reductstore/reductstore/pull/291)
- `GET /api/v1/:bucket/:entry/batch` endpoint to read a bunch of
  records, [PR-294](https://github.com/reductstore/reductstore/pull/294)
- `HEAD /api/v1/b/:bucket_name/:entry_name` and `HEAD /api/v1/b/:bucket_name/:entry_name/batch`
  endpoints, [PR-296]https://github.com/reductstore/reductstore/pull/296)

### Changed

- Concise format for headers in `GET /api/v1/:bucket/:entry/batch`
  response, [PR-298](https://github.com/reductstore/reductstore/pull/298)

## [1.4.1] - 2023-06-27

### Fixed

- Stuck empty entries, [PR-302](https://github.com/reductstore/reductstore/pull/302)

## [1.4.0] - 2023-06-09

### Fixed

- Panic when an invalid utf-8 received as a label value, [PR-290](https://github.com/reductstore/reductstore/pull/290)
- Writing record for clients which don't support for Expect
  header, [PR-293](https://github.com/reductstore/reductstore/pull/293)

## [1.4.0-beta.1] - 2023-06-03

### Changed

- Update web console to 1.2.2, [PR-287](https://github.com/reductstore/reductstore/pull/287)

### Fixed

- Parsing non-string quota type, [PR-286](https://github.com/reductstore/reductstore/pull/286)
- Show file paths in logs without registry path, [PR-288](https://github.com/reductstore/reductstore/pull/288)

## [1.4.0-alpha.3] - 2023-05-29

### Fixed

- Return `init-token` to token list, [PR-280](https://github.com/reductstore/reductstore/pull/280)
- First query ID is 1, [PR-281](https://github.com/reductstore/reductstore/pull/281)
- Showing permissions in `GET /api/v1/tokens`, [PR-282](https://github.com/reductstore/reductstore/pull/282)
- Remove removed bucket from token permissions, [PR-283](https://github.com/reductstore/reductstore/pull/283)
- Build on Windows and macOS, [PR-284](https://github.com/reductstore/reductstore/pull/284)

## [1.4.0-alpha.2] - 2023-05-26

### Fixed

- Cargo package, [PR-278](https://github.com/reductstore/reductstore/pull/278)

## [1.4.0-alpha.1] - 2023-05-22

### Added

- Continuous query `GET /api/v1/:bucket/:entry/q?continuous=true|false`,
  [PR-248](https://github.com/reductstore/reductstore/pull/248)
- Build ARM64 Docker image
- Integration of Rust, [PR-251](https://github.com/reductstore/reductstore/pull/251)
- Print build commit and date in logs, [PR-271](https://github.com/reductstore/reductstore/pull/271)
- Re-build ARM64 Docker image for Rust, [PR-274](https://github.com/reductstore/reductstore/pull/274)
- Publish crate to crates.io, [PR-275](https://github.com/reductstore/reductstore/pull/275)

### Changed

- New public Docker repository `reduct/store`, [PR-246](https://github.com/reductstore/reductstore/pull/246)
- Speed up loading entries at start, [PR-250](https://github.com/reductstore/reductstore/pull/250)
- Rewrite static asset management in Rust, [PR-252](https://github.com/reductstore/reductstore/pull/252)
- Rewrite token authentication module in Rust, [PR-255](https://github.com/reductstore/reductstore/pull/255)
- Rewrite storage module in Rust, [PR-257](https://github.com/reductstore/reductstore/pull/257)
- Rewrite HTTP layer in Rust, [PR-259](https://github.com/reductstore/reductstore/pull/259)

### Removed

- Disable Windows and Macos builds because of migration on
  Rust, [PR-251](https://github.com/reductstore/reductstore/pull/251)

### Fixed

- GET /api/v1/me endpoint for disabled authentication, [PR-245](https://github.com/reductstore/reductstore/pull/245)
- Error handling when a client closes a connection, [PR-263](https://github.com/reductstore/reductstore/pull/263)
- Allow null quota type in bucket settings, [PR-264](https://github.com/reductstore/reductstore/pull/264)
- Writing belated data, [PR-265](https://github.com/reductstore/reductstore/pull/265)
- Fix searching record by timestamp, [PR-266](https://github.com/reductstore/reductstore/pull/266)
- Graceful shutdown, [PR-267](https://github.com/reductstore/reductstore/pull/267)
- Access to a block descriptor from several threads, [PR-268](https://github.com/reductstore/reductstore/pull/268)
- Handling unix SIGTERM signal, [PR-269](https://github.com/reductstore/reductstore/pull/269)
- Encoding non-text assets of Web Console, [PR-270](https://github.com/reductstore/reductstore/pull/270)
- Pass hash commit into docker image, [PR-272](https://github.com/reductstore/reductstore/pull/272)
- Build snap package in CI, [PR-273](https://github.com/reductstore/reductstore/pull/273)

## [1.3.2] - 2023-03-10

### Added

- Build and publish snap, [PR-241](https://github.com/reductstore/reductstore/pull/241)

### Changed

- Fetch Web Console from cmake, [PR-239](https://github.com/reductstore/reductstore/pull/239)
- Install snap as a daemon, [PR-240](https://github.com/reductstore/reductstore/pull/240)

### Fixed

- Begin time 0 is valid for a block, [PR-242](https://github.com/reductstore/reductstore/pull/242)

## [1.3.1] - 2023-02-03

### Fixed

- Querying when a block doesn't have records for certain
  labels, [PR-235](https://github.com/reductstore/reductstore/pull/235)

## [1.3.0] - 2023-01-26

### Added

- Labels for `POST|GET /api/v1/:bucket/:entry` as headers with
  prefix `x-reduct-label-`, [PR-224](https://github.com/reductstore/reductstore/pull/224)
- `include-<label>` and `exclude-<label>` query parameters for query endpoint
  `GET /api/v1/:bucket/:entry/q`, [PR-226](https://github.com/reductstore/reductstore/pull/226)
- Store the `Content-Type` header received for a record while writing it, so that the record may be returned with the
  same header, [PR-231](https://github.com/reductstore/reductstore/pull/231)

### Changed

- Project license AGPLv3 to MPL-2.0, [PR-221](https://github.com/reductstore/reductstore/pull/221)
- Rename error header `-x-reduct-error`
  to `x-reduct-error`, [PR-230](https://github.com/reductstore/reductstore/pull/230)
- Update Web Console to v1.2.0, [PR-232](https://github.com/reductstore/reductstore/pull/232)

## [1.2.3] - 2023-01-02

### Fixed

- Crashing when post request is aborted by client, [PR-223](https://github.com/reductstore/reductstore/pull/223)

## [1.2.2] - 2022-12-20

### Fixed

- Token validation for anonymous access, [PR-217](https://github.com/reductstore/reductstore/pull/217)

## [1.2.1] - 2022-12-19

### Fixed

- Docker image command

## [1.2.0] - 2022-12-18

### Added:

- `GET /api/v1/me` endpoint to get current
  permissions, [PR-202](https://github.com/reductstore/reductstore/pull/208)
- Send error message in `-x-reduct-error`header [PR-213](https://github.com/reductstore/reductstore/pull/213)

### Changed:

- Consistent token and bucket management, [PR-208](https://github.com/reductstore/reductstore/pull/208)
- Rebranding: update project name, CMakeTargets and docs, [PR-215](https://github.com/reductstore/reductstore/pull/215)

### Fixed:

- HTTP statuses for `GET /api/v1/:bucket/:entry/q` and `POST /api/v1/:bucket/:entry`
  , [PR-212](https://github.com/reductstore/reductstore/pull/212)

## [1.1.1] - 2022-12-08

### Fixed:

- A crush when we handle input chunks after an HTTP
  error, [PR-206](https://github.com/reductstore/reductstore/pull/206)

## [1.1.0] - 2022-11-27

### Added:

- Implement Token API, [PR-199](https://github.com/reductstore/reductstore/pull/199)

### Fixed:

- Link to Entry API in documentation, [PR-194](https://github.com/reductstore/reductstore/pull/194)
- No error body for HEAD `/b/:bucket_name`, [PR-196](https://github.com/reductstore/reductstore/pull/196)
- Use `GET /tokens` instead of `/tokens/list`, [PR-200](https://github.com/reductstore/reductstore/pull/200)

### Changed:

- Always override init-token, [PR-201](https://github.com/reductstore/reductstore/pull/201)
- Update Web Console to v1.1.0, [PR-204](https://github.com/reductstore/reductstore/pull/204)

## [1.0.1] - 2022-10-09

### Added:

- Print 404 error to logs in debug mode, [PR-187](https://github.com/reductstore/reductstore/pull/187)

### Fixed:

- Build MacOs in pipeline, [PR-188](https://github.com/reductstore/reductstore/pull/188)
- Parsing endpoint url to print it in logs, [PR-190](https://github.com/reductstore/reductstore/pull/190)
- Handling negative timestamps, [PR-191](https://github.com/reductstore/reductstore/pull/191)

## [1.0.0] - 2022-10-03

### Added:

- Web Console v1.0.0. [PR-184](https://github.com/reductstore/reductstore/pull/184)

### Removed:

- GET `/bucketname/entryname/list` endpoint, [PR-164](https://github.com/reductstore/reductstore/pull/164)
- POST `/auth/refresh` endpoint, [PR-177](https://github.com/reductstore/reductstore/pull/177)

### Changed:

- Refactor HTTP API layer, [PR-179](https://github.com/reductstore/reductstore/pull/179)
- Prefix `/api/v1/` for all endpoints, [PR-182](https://github.com/reductstore/reductstore/pull/182)

### Fixed:

- Segfault during overriding a record, [PR-183](https://github.com/reductstore/reductstore/pull/183)
- Access to Web Console when authentication is
  enabled, [PR-185](https://github.com/reductstore/reductstore/pull/185)

### Security:

- Check bucket and entry name with regex, [PR-181](https://github.com/reductstore/reductstore/pull/181)

## [0.9.0] - 2022-09-18

### Added:

- Build a static executable for AMD64 and upload it to release from
  CI, [PR-171](https://github.com/reductstore/reductstore/pull/171)
- Build on MacOS, [PR-173](https://github.com/reductstore/reductstore/pull/173)
- Build on Windows, [PR-174](https://github.com/reductstore/reductstore/pull/174)

### Changed:

- Web Console v0.5.0, [PR-175](https://github.com/reductstore/reductstore/pull/175)

## [0.8.0] - 2022-08-26

### Added:

- Web Console v0.4.0
- `Connection` header, [PR-154](https://github.com/reductstore/reductstore/pull/154)
- Publish image to DockerHub, [PR-162](https://github.com/reductstore/reductstore/pull/162)
- Use API token as an access token, [PR-167](https://github.com/reductstore/reductstore/pull/167)

### Fixed:

- Ignoring error code after a failed bucket update, [PR-161](https://github.com/reductstore/reductstore/pull/161)
- Infinite loop in Bucket::KeepQuota, [PR-146](https://github.com/reductstore/reductstore/pull/146)
- Waiting data from HTTP client if it aborts
  connection, [PR-151](https://github.com/reductstore/reductstore/pull/151)
- Writing record when current block is broken, [PR-15-](https://github.com/reductstore/reductstore/pull/153)
- Closing uSocket, [PR-154](https://github.com/reductstore/reductstore/pull/154)
- Removing broken block when it keeps quota, [PR-155](https://github.com/reductstore/reductstore/pull/155)
- Sending headers twice, [PR-156](https://github.com/reductstore/reductstore/pull/156)
- Direction to `cd` into the `build/` directory while building the server
  locally, [PR-159](https://github.com/reductstore/reductstore/pull/159)

### Changed:

- Duplication of timestamps is not allowed, [PR-147](https://github.com/reductstore/reductstore/pull/147)
- Update dependencies, [PR-163](https://github.com/reductstore/reductstore/pull/163)

### Deprecated:

- GET `/auth/refersh` endpoint and access token, [PR-167](https://github.com/reductstore/reductstore/pull/167)

## [0.7.1] - 2022-07-30

### Fixed:

- Opening Web Console, [PR-143](https://github.com/reductstore/reductstore/pull/143)

## [0.7.0] - 2022-07-29

### Added:

- Web Console v0.3.0, [PR-133](https://github.com/reductstore/reductstore/pull/133)
- GET `/b/:bucket/:entry/q?` endpoint for iterating
  data, [PR-141](https://github.com/reductstore/reductstore/pull/141)

### Changed:

- Use `Keep a log` format for CHANGELOG, [PR-136](https://github.com/reductstore/reductstore/pull/136)
- SI for max block and read chunk sizes, [PR-137](https://github.com/reductstore/reductstore/pull/137)
- SHA256 hash for API token is optional, [PR-139](https://github.com/reductstore/reductstore/pull/139)

### Fixed:

- Typo in API documentation, [PR-124](https://github.com/reductstore/reductstore/pull/124)
- Style in documentation, [PR-129](https://github.com/reductstore/reductstore/pull/129)

## [0.6.1] - 2022-06-25

### Added:

- Use Web Console v0.2.1, [PR-120](https://github.com/reductstore/reductstore/pull/120)

## [0.6.0] - 2022-06-25

### Added:

- `Content-Type` header to responses, [PR-107](https://github.com/reductstore/reductstore/pull/107)
- `max_block_records` to bucket settings, [PR-108](https://github.com/reductstore/reductstore/pull/108)
- HEAD `/alive` method for health check, [PR-114](https://github.com/reductstore/reductstore/pull/114)

### Changed:

- Filter unfinished records in GET /b/:bucket/:entry/list
  endpoint, [PR-106](https://github.com/reductstore/reductstore/pull/106)

### Fixed:

- Web Console for RS_API_BASE_PATH, [PR-92](https://github.com/reductstore/reductstore/pull/92)
- Wasting disk space in XFS filesystem, [PR-100](https://github.com/reductstore/reductstore/pull/100)
- Base path in server url, [PR-105](https://github.com/reductstore/reductstore/pull/105)
- Updating record state in asynchronous write
  operation, [PR-109](https://github.com/reductstore/reductstore/pull/109)
- SEGFAULT when entry removed but async writer is
  alive, [PR-110](https://github.com/reductstore/reductstore/pull/110)
- Removing a block with active readers or
  writers, [PR-111](https://github.com/reductstore/reductstore/pull/111)
- Loading bucket settings from disk, [PR-112](https://github.com/reductstore/reductstore/pull/112)
- 404 error for react routes, [PR-116](https://github.com/reductstore/reductstore/pull/116)
- No token error message, [PR-118](https://github.com/reductstore/reductstore/pull/118)
- Updating bucket settings, [PR-119](https://github.com/reductstore/reductstore/pull/119)
- Benchmarks and refactor block management [PR-99](https://github.com/reductstore/reductstore/pull/99)
- CURL to deploy image [PR-104](https://github.com/reductstore/reductstore/pull/104)

### Changed:

- Optimise write operation, [PR-96](https://github.com/reductstore/reductstore/pull/96)
- Disable SSL verification in API tests, [PR-113](https://github.com/reductstore/reductstore/pull/113)

## [0.5.1] - 2022-05-24

### Fixed:

- GET `/b/:bucket/:entry` to avoid creating an empty
  entry, [PR-95](https://github.com/reductstore/reductstore/pull/95)
- Update of bucket settings, [PR-138](https://github.com/reductstore/reductstore/pull/138)

## [0.5.0] - 2022-05-15

### Added:

- Web Console, [PR-77](https://github.com/reductstore/reductstore/pull/77)
- Add default settings for a new bucket in GET /info, [PR-87](https://github.com/reductstore/reductstore/pull/87)
- Link to JS SDK to documentation, [PR-88](https://github.com/reductstore/reductstore/pull/88)

### Changed:

- Only HTTP errors 50x in the logs, [PR-84](https://github.com/reductstore/reductstore/issues/84)

### Fixed:

- CORS functionality, [PR-72](https://github.com/reductstore/reductstore/pull/72)
- Quota policy, [PR-83](https://github.com/reductstore/reductstore/pull/83)

## [0.4.3] - 2022-05-01

### Fixed:

- Sending big blobs [PR-80](https://github.com/reductstore/reductstore/pull/80)
- Handling offset in tryEnd [PR-81](https://github.com/reductstore/reductstore/pull/81)

## [0.4.2] - 2022-04-30

### Fixed:

- Deadlock during sending data, [PR-78](https://github.com/reductstore/reductstore/pull/78)

## [0.4.1] - 2022-04-04

### Fixed:

- Timestamp for oldest record, [PR-68](https://github.com/reductstore/reductstore/pull/68)

## [0.4.0] - 2022-04-01

### Added:

- Asynchronous write/read operations with data blocks, [PR-62](https://github.com/reductstore/reductstore/pull/62)

### Fixed:

- Searching start block in Entry List request, [PR-61](https://github.com/reductstore/reductstore/pull/61)
- Aborting GET requests, [PR-64](https://github.com/reductstore/reductstore/pull/64)

### Changed:

- Block structure in entry, [PR-58](https://github.com/reductstore/reductstore/pull/58)

## [0.3.0] - 2022-03-14

### Added

- Secure HTTP, [PR-49](https://github.com/reductstore/reductstore/pull/49)
- Stats and list entries to GET /b/:bucket method with
  , [PR-51](https://github.com/reductstore/reductstore/pull/51)
- Access to the latest record, [PR-53](https://github.com/reductstore/reductstore/pull/53)

### Fixed:

- Sending two responses for HTTP error, [PR-48](https://github.com/reductstore/reductstore/pull/48)

### Changed:

- Replace nholmann/json with Protobuf, [PR-47](https://github.com/reductstore/reductstore/pull/47)

## [0.2.1] - 2022-03-07

### Fixed:

- Crushing when API token is wrong, [PR-42](https://github.com/reductstore/reductstore/pull/42)
- Order of authentication checks, [PR-43](https://github.com/reductstore/reductstore/pull/43)

## [0.2.0] - 2022-02-26

### Added:

- HEAD method to Bucket API, [PR-30](https://github.com/reductstore/reductstore/pull/30)
- Extends information from GET method of Server API, [PR-33](https://github.com/reductstore/reductstore/pull/33)
- GET /list end point to browse buckets, [PR-34](https://github.com/reductstore/reductstore/pull/34)
- Bearer token authentication, [PR-36](https://github.com/reductstore/reductstore/pull/36)

### Changed:

- PUT method of Bucket API has optional parameters, [PR-32](https://github.com/reductstore/reductstore/pull/32)

### Fixed:

- Docker build on ARM32, [PR-29](https://github.com/reductstore/reductstore/pull/29)
- IBucket::List error 500 for timestamps between
  blocks, [PR-31](https://github.com/reductstore/reductstore/pull/31)
- Wrong parameters in Entry API documentation, [PR-38](https://github.com/reductstore/reductstore/pull/38)

## [0.1.1] - 2022-02-13

### Fixed:

- Default folder for data in Docker image, [PR-23](https://github.com/reductstore/reductstore/pull/23)

## [0.1.0] - 2022-01-24

- Initial release with basic HTTP API and FIFO bucket quota

[Unreleased]: https://github.com/reductstore/reductstore/compare/v1.17.1...HEAD
[1.17.1]: https://github.com/reductstore/reductstore/compare/v1.17.1...v1.17.1
[1.17.0]: https://github.com/reductstore/reductstore/compare/v1.16.3...v1.17.0
[1.16.3]: https://github.com/reductstore/reductstore/compare/v1.16.2...v1.16.3
[1.16.2]: https://github.com/reductstore/reductstore/compare/v1.16.1...v1.16.2
[1.16.1]: https://github.com/reductstore/reductstore/compare/v1.16.0...v1.16.1
[1.16.0]: https://github.com/reductstore/reductstore/compare/v1.15.6...v1.16.0
[1.15.6]: https://github.com/reductstore/reductstore/compare/v1.15.5...v1.15.6
[1.15.5]: https://github.com/reductstore/reductstore/compare/v1.15.4...v1.15.5
[1.15.4]: https://github.com/reductstore/reductstore/compare/v1.15.3...v1.15.4
[1.15.3]: https://github.com/reductstore/reductstore/compare/v1.15.2...v1.15.3
[1.15.2]: https://github.com/reductstore/reductstore/compare/v1.15.1...v1.15.2
[1.15.1]: https://github.com/reductstore/reductstore/compare/v1.15.0...v1.15.1
[1.15.0]: https://github.com/reductstore/reductstore/compare/v1.14.8...v1.15.0
[1.14.8]: https://github.com/reductstore/reductstore/compare/v1.14.7...v1.14.8
[1.14.7]: https://github.com/reductstore/reductstore/compare/v1.14.6...v1.14.7
[1.14.6]: https://github.com/reductstore/reductstore/compare/v1.14.5...v1.14.6
[1.14.5]: https://github.com/reductstore/reductstore/compare/v1.14.4...v1.14.5
[1.14.4]: https://github.com/reductstore/reductstore/compare/v1.14.3...v1.14.4
[1.14.3]: https://github.com/reductstore/reductstore/compare/v1.14.2...v1.14.3
[1.14.2]: https://github.com/reductstore/reductstore/compare/v1.14.1...v1.14.2
[1.14.1]: https://github.com/reductstore/reductstore/compare/v1.14.0...v1.14.1
[1.14.0]: https://github.com/reductstore/reductstore/compare/v1.13.5...v1.14.0
[1.13.5]: https://github.com/reductstore/reductstore/compare/v1.13.4...v1.13.5
[1.13.4]: https://github.com/reductstore/reductstore/compare/v1.13.3...v1.13.4
[1.13.3]: https://github.com/reductstore/reductstore/compare/v1.13.2...v1.13.3
[1.13.2]: https://github.com/reductstore/reductstore/compare/v1.13.1...v1.13.2
[1.13.1]: https://github.com/reductstore/reductstore/compare/v1.13.0...v1.13.1
[1.13.0]: https://github.com/reductstore/reductstore/compare/v1.12.4...v1.13.0
[1.12.4]: https://github.com/reductstore/reductstore/compare/v1.12.3...v1.12.4
[1.12.3]: https://github.com/reductstore/reductstore/compare/v1.12.2...v1.12.3
[1.12.2]: https://github.com/reductstore/reductstore/compare/v1.12.1...v1.12.2
[1.12.1]: https://github.com/reductstore/reductstore/compare/v1.12.0...v1.12.1
[1.12.0]: https://github.com/reductstore/reductstore/compare/v1.11.1...v1.12.0
[1.11.2]: https://github.com/reductstore/reductstore/compare/v1.11.1...v1.11.2
[1.11.1]: https://github.com/reductstore/reductstore/compare/v1.11.0...v1.11.1
[1.11.0]: https://github.com/reductstore/reductstore/compare/v1.10.1...v1.11.0
[1.10.1]: https://github.com/reductstore/reductstore/compare/v1.10.0...v1.10.1
[1.10.0]: https://github.com/reductstore/reductstore/compare/v1.9.5...v1.10.0
[1.9.5]: https://github.com/reductstore/reductstore/compare/v1.9.4...v1.9.5
[1.9.4]: https://github.com/reductstore/reductstore/compare/v1.9.3...v1.9.4
[1.9.3]: https://github.com/reductstore/reductstore/compare/v1.9.2...v1.9.3
[1.9.2]: https://github.com/reductstore/reductstore/compare/v1.9.1...v1.9.2
[1.9.1]: https://github.com/reductstore/reductstore/compare/v1.9.0...v1.9.1
[1.9.0]: https://github.com/reductstore/reductstore/compare/v1.8.2...v1.9.0
[1.8.2]: https://github.com/reductstore/reductstore/compare/v1.8.1...v1.8.2
[1.8.1]: https://github.com/reductstore/reductstore/compare/v1.8.0...v1.8.1
[1.8.0]: https://github.com/reductstore/reductstore/compare/v1.7.3...v1.8.0
[1.7.3]: https://github.com/reductstore/reductstore/compare/v1.7.2...v1.7.3
[1.7.2]: https://github.com/reductstore/reductstore/compare/v1.7.1...v1.7.2
[1.7.1]: https://github.com/reductstore/reductstore/compare/v1.7.0...v1.7.1
[1.7.0]: https://github.com/reductstore/reductstore/compare/v1.6.2...v1.7.0
[1.6.2]: https://github.com/reductstore/reductstore/compare/v1.6.1...v1.6.2
[1.6.1]: https://github.com/reductstore/reductstore/compare/v1.6.0...v1.6.1
[1.6.0]: https://github.com/reductstore/reductstore/compare/v1.5.1...v1.6.0
[1.5.1]: https://github.com/reductstore/reductstore/compare/v1.5.0...v1.5.1
[1.5.0]: https://github.com/reductstore/reductstore/compare/v1.4.1...v1.5.0
[1.4.1]: https://github.com/reductstore/reductstore/compare/v1.4.0...v1.4.1
[1.4.0]: https://github.com/reductstore/reductstore/compare/v1.4.0-beta.1...v1.4.0
[1.4.0-beta.1]: https://github.com/reductstore/reductstore/compare/v1.4.0-alpha.2...v1.4.0-beta.1
[1.4.0-alpha.2]: https://github.com/reductstore/reductstore/compare/v1.4.0-alpha.1...v1.4.0-alpha.2
[1.4.0-alpha.1]: https://github.com/reductstore/reductstore/compare/v1.3.2...v1.4.0-alpha.1
[1.3.2]: https://github.com/reductstore/reductstore/compare/v1.3.1...v1.3.2
[1.3.1]: https://github.com/reductstore/reductstore/compare/v1.3.0...v1.3.1
[1.3.0]: https://github.com/reductstore/reductstore/compare/v1.2.3...v1.3.0
[1.2.3]: https://github.com/reductstore/reductstore/compare/v1.2.2...v1.2.3
[1.2.2]: https://github.com/reductstore/reductstore/compare/v1.2.1...v1.2.2
[1.2.1]: https://github.com/reductstore/reductstore/compare/v1.2.0...v1.2.1
[1.2.0]: https://github.com/reductstore/reductstore/compare/v1.1.1...v1.2.0
[1.1.1]: https://github.com/reductstore/reductstore/compare/v1.1.0...v1.1.1
[1.1.0]: https://github.com/reductstore/reductstore/compare/v1.0.0...v1.1.0
[1.0.1]: https://github.com/reductstore/reductstore/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/reductstore/reductstore/compare/v0.9.0...v1.0.0
[0.9.0]: https://github.com/reductstore/reductstore/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/reductstore/reductstore/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/reductstore/reductstore/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/reductstore/reductstore/compare/v0.6.1...v0.7.0
[0.6.1]: https://github.com/reductstore/reductstore/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/reductstore/reductstore/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/reductstore/reductstore/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/reductstore/reductstore/compare/v0.4.3...v0.5.0
[0.4.3]: https://github.com/reductstore/reductstore/compare/v0.4.2...v0.4.3
[0.4.2]: https://github.com/reductstore/reductstore/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/reductstore/reductstore/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/reductstore/reductstore/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/reductstore/reductstore/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/reductstore/reductstore/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/reductstore/reductstore/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/reductstore/reductstore/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/reductstore/reductstore/releases/tag/v0.1.0
