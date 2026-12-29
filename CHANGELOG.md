# Changelog

All notable changes to `@local-docker-to-mcp/worker-sdk`. Versions are git tags `vX.Y.Z`.
SDK major = Worker Protocol major.

## 1.0.1 — 2026-12-29

### Changed
- **Drain-aware high loop (protocol §6).** Straight after a high receive that returned messages, the
  next high receive uses `WaitTimeSeconds=0`. An empty high queue is noticed at once, so normal jobs
  resume as soon as a high burst is drained. In 1.0.0 they could wait up to 20 s for the high loop's
  next long poll. There is no wire change. Normal-loop gating and the overflow release are unchanged.

### Documentation
- README: lease transfer on re-registration (protocol §4). There is no SDK code change for it; the
  gateway side ships in TASK-007.
- README: a deployment checklist (git in the build stage, `stop_grace_period: 30s`, non-root user,
  stable `instanceId`).

## 1.0.0 — 2026-12-29

- First release: the worker side of Worker Protocol v1. It covers registration and re-registration,
  heartbeats, cancellation, credential refresh, two-loop priority polling, visibility extension,
  start, progress and result posting with size limits, backoff with full jitter, graceful drain,
  local Ajv validation, an echo example with a Dockerfile, and a live integration test.
