# AGENTS.md

## Project Overview

`k8swatcher` is a small, single-package Go library (`package k8swatcher`) that wraps Kubernetes `client-go` pod `List` and `Watch` calls with:
- Initial state listing followed by continuous watching
- Automatic reconnection with exponential backoff (`github.com/vimeo/go-retry`)
- Recovery from HTTP 410 (`Gone`) stale `ResourceVersion` errors via full resynchronization and state-diff event synthesis
- Per-callback goroutine dispatch with sequential delivery guarantees

### Module & Compatibility Notes
- **Module path**: `github.com/vimeo/k8swatcher` (in `go.mod`), Apache 2.0 licensed.
- **Go version**: CI tests against Go 1.26 and 1.27; Go 1.26 features are allowed.
- **Kubernetes dependencies**: `k8s.io/api`, `k8s.io/apimachinery`, and `k8s.io/client-go` are pinned to `v0.22.2`. Do not upgrade dependencies unless requested.

## Repository Layout

- `k8s_pod_watcher.go`: Public API (`PodWatcher`, `NewPodWatcher`, `NewPodWatcherOptions`, `InitKubernetesInClusterClient`, `InitKubernetesExtraClusterClient`, `PodEvent` and concrete event types, `EventCallback`, `Logger`, `ResourceVersion`) and the `Run` / `initialPods` / `resync` / `watch` / `cbRunner` implementation.
- `k8s_pod_tracker.go`: Unexported `podTracker` maintaining `lastStatus map[string]*k8score.Pod` and `lastVersion ResourceVersion` to diff pod state during resyncs (`recordEvent`, `synthesizeEvent`, `findRemoveDeadPods`).
- `k8s_pod_watcher_test.go`: Table-driven tests covering initial listing (`TestListInitialPods`), list+watch+reconnect (`TestListWatchPods`), error recovery and 410 resyncs (`TestPodWatcherErrorRecovery`), and pod readiness (`TestPodReady`).
- `k8s_pod_tracker_test.go`: Unit tests for `podTracker` dead-pod detection (`TestPodTrackerCreateDelete`).
- `.github/workflows/go.yml`: GitHub Actions CI running on `macOS-latest` and `ubuntu-latest` across Go `1.26` and `1.27`.

## Architecture & Key Invariants

### Callback Execution & Shutdown
- During `initialPods` (at the beginning of `Run`), `CreatePod` events for existing non-terminated pods (skipping `PodFailed` and `PodSucceeded`) and the trailing `InitialListComplete` event are invoked **synchronously in-band** before callback goroutines are started.
- After `initialPods`, `Run` launches one `cbRunner` goroutine per registered `EventCallback`, each fed by its own buffered channel (`2*npods + 32`).
- **Sequential guarantee**: A single callback is never invoked concurrently with itself (tests intentionally append to an unlocked slice under `-race` to enforce this), while multiple registered callbacks execute concurrently with each other.
- On shutdown, `Run` closes all callback channels and waits on the `sync.WaitGroup` so every `cbRunner` finishes draining before `Run` returns.

### `PodEvent` & `Continues()` Contract
- Concrete `PodEvent` implementations: `*CreatePod`, `*ModPod`, `*DeletePod`, and `*InitialListComplete`.
- `Continues() == true` indicates more events from the same `ResourceVersion` snapshot follow:
  - Initial list: all `CreatePod` events have `continues: true`; `InitialListComplete` terminates the snapshot with `Continues() == false`.
  - Resync: `podTracker.findRemoveDeadPods` runs before dispatching synthesized events so `continues` is `true` for every event except the final event in the resync batch (whether a synthesized `CreatePod`/`ModPod` or the last `DeletePod`).
  - Live watch events always have `continues: false`.
- If adding a new `PodEvent` implementation, update `setContinues` (which panics on unhandled types) and `podTracker.recordEvent` as appropriate.

### Watch Lifecycle, Reconnects, and Resyncs
- `podTracker` is accessed exclusively from the `Run` goroutine (no internal locking).
- Watch stream closure (`ErrResultsClosed`) updates the watch `ResourceVersion` to the last seen pod version and reconnects with `retry.DefaultBackoff()`. Backoff resets if the previous watch ran longer than `backoffResetThreshold` (1 hour).
- `Watch()` startup errors:
  - HTTP 410 (`k8serrors.APIStatus` with `Code == http.StatusGone`): triggers `resync()`.
  - `net.OpError` (checked via `errors.As`): retries after backoff.
  - All other errors: returned immediately from `Run`.
- Inline `watch.Error` events carrying `*k8smeta.Status` with `Code == http.StatusGone` stop the watch, drain `ResultChan()`, and trigger `resync()`.
- Whenever stopping a watch early (`ctx.Done()` or `errVersionGone`), always call `podWatch.Stop()` and drain `resCh` to avoid leaking `client-go` watcher goroutines.

### Pod Readiness & Pointer Safety
- `CreatePod.IsReady()` and `ModPod.IsReady()` delegate to `podIsReady`: returns `true` only when `Status.Phase == PodRunning`, `DeletionTimestamp == nil`, and `Status.Conditions` contains `PodReady` with `ConditionTrue`.
- When iterating `initPods.Items` slices, index `&initPods.Items[i]` rather than taking the address of a copied range value variable.
- `synthesizeEvent` compares `pod.Status` and `pod.ObjectMeta` with `reflect.DeepEqual` to suppress no-op `ModPod` events during resync.

## Verification & CI Checks

Run all checks that CI enforces (see `.github/workflows/go.yml`) before finishing changes:

```sh
# 1. Formatting (must produce no output)
gofmt -l $(find . -name '*.go')

# 2. Vet
go vet ./...

# 3. Staticcheck
go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...

# 4. Tests (run twice to catch flakiness)
go test -v -count 2 ./...

# 5. Race detector tests
go test -race -v -count 2 ./...
```

## Testing & Maintenance Guidelines

- Keep tests hermetic without requiring a live Kubernetes cluster; use `k8s.io/client-go/kubernetes/fake`, `watch.NewRaceFreeFake()`, `watch.NewFakeWithChanSize(...)`, or the `dummyPods` / `fakeCoreK8sClient` test doubles in `k8s_pod_watcher_test.go`.
- Use `tbWrap` as `PodWatcher.Logger` in tests so watcher logs route through `t.Logf`.
- In `.github/workflows/`, pin GitHub Actions to full commit SHAs with a trailing version comment (e.g., `# v5`).
