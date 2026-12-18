# AGENTS.md

## Project Overview

`k8swatcher` is a small, single-package Go library (`package k8swatcher`) that wraps Kubernetes `client-go` `List` and `Watch` calls for Pods, PersistentVolumeClaims (PVCs), ConfigMaps, and arbitrary Kubernetes resources via an exported generic core with:
- Initial state listing followed by continuous watching
- Automatic reconnection with exponential backoff (`github.com/vimeo/go-retry`)
- Recovery from HTTP 410 (`Gone`) stale `ResourceVersion` errors via full resynchronization and state-diff event synthesis
- Per-callback goroutine dispatch with sequential delivery guarantees

### Module & Compatibility Notes
- **Module path**: `github.com/vimeo/k8swatcher` (in `go.mod`), Apache 2.0 licensed.
- **Go version**: `go.mod` specifies `go 1.26.0`; CI tests against Go 1.26 and 1.27; Go 1.26 features are allowed.
- **Kubernetes dependencies**: `k8s.io/api`, `k8s.io/apimachinery`, and `k8s.io/client-go` are at `v0.37.3`.

## Repository Layout

- `client.go`: Kubernetes client initialization helpers (`InitKubernetesInClusterClient`, `InitKubernetesExtraClusterClient`).
- `events.go`: Shared `ResourceVersion`, generic `Event[T]` interface, `ResourceEventCallback[T]`, `CreateEvent[T]`, `ModEvent[T]`, `DeleteEvent[T]`, and `InitialListComplete`.
- `tracker.go`: Unexported `resourceTracker[T]` maintaining `lastStatus map[string]T` and `lastVersion ResourceVersion` to diff state during resyncs (`recordEvent`, `synthesizeEvent`, `findRemoveDead`) using `semanticEqualIgnoreRV`.
- `watcher.go`: Generic `Watcher[T]`, `WatcherOptions[T]`, `ListerWatcher[T]`, `ListerWatcherFuncs[T]`, `Logger`, `ErrResultsClosed`, and the `Run` / `initialList` / `resync` / `watch` / `cbRunner` implementation.
- `k8s_pod_watcher.go`: Backwards-compatible `PodWatcher` thin wrapper around `Watcher[*corev1.Pod]`, `PodWatcherOptions` (including `IncludeTerminatedOnInitialList`), `PodListerWatcher`, `PodEvent`, `CreatePod`, `ModPod`, and `DeletePod`.
- `k8s_pvc_watcher.go`: `PVCListerWatcher` and `NewPVCWatcher` returning `*Watcher[*corev1.PersistentVolumeClaim]`.
- `k8s_configmap_watcher.go`: `ConfigMapListerWatcher` and `NewConfigMapWatcher` returning `*Watcher[*corev1.ConfigMap]`.
- `tracker_test.go`: Unit tests for `resourceTracker` dead-resource detection and `synthesizeEvent` semantic equality.
- `watcher_test.go`: Unit tests for generic `Watcher[T]` (`PrevDef`, `Continues()`, concurrent callbacks, startup error handling).
- `k8s_pod_watcher_test.go`: Table-driven tests for `PodWatcher` initial listing, options, watch+reconnect, error recovery, and readiness.
- `k8s_pvc_watcher_test.go`: Table-driven tests for `NewPVCWatcher` watch/reconnect and 410 resync semantic quantity equality.
- `k8s_configmap_watcher_test.go`: Table-driven tests for `NewConfigMapWatcher` watch/reconnect and 410 resync `Data`/`BinaryData` diffs.
- `.github/workflows/go.yml`: GitHub Actions CI running on `macOS-latest` and `ubuntu-latest` across Go `1.26` and `1.27`.

## Architecture & Key Invariants

### Callback Execution & Shutdown
- During `initialList` (at the beginning of `Run`), `CreateEvent`s (filtered by `InitialFilter` if set; `PodWatcher` defaults to skipping `PodFailed` and `PodSucceeded` unless `IncludeTerminatedOnInitialList` is true) and the trailing `InitialListComplete` event are invoked **synchronously in-band** before callback goroutines are started.
- After `initialList`, `Run` launches one `cbRunner` goroutine per registered callback, each fed by its own buffered channel (`2*nitems + 32`).
- **Sequential guarantee**: A single callback is never invoked concurrently with itself (tests intentionally append to an unlocked slice under `-race` to enforce this), while multiple registered callbacks execute concurrently with each other.
- On shutdown, `Run` closes all callback channels and waits on the `sync.WaitGroup` so every `cbRunner` finishes draining before `Run` returns.
- `logger` is unexported on `Watcher` and `PodWatcher`; it is configured exclusively via the constructor options struct (`WatcherOptions.Logger` / `PodWatcherOptions.Logger`).

### `Event` & `Continues()` Contract
- Concrete `Event[T]` implementations: `*CreateEvent[T]`, `*ModEvent[T]`, `*DeleteEvent[T]`, and `*InitialListComplete` (`PodWatcher` translates these to `*CreatePod`, `*ModPod`, `*DeletePod`, and `*InitialListComplete`).
- `ModEvent`, `DeleteEvent`, `ModPod`, and `DeletePod` carry `PrevDef` (the last-seen cached definition prior to the modification/deletion, or zero/nil if untracked).
- `Continues() == true` indicates more events from the same `ResourceVersion` snapshot follow:
  - Initial list: all `CreateEvent` / `CreatePod` events have `continues: true`; `InitialListComplete` terminates the snapshot with `Continues() == false`.
  - Resync: `resourceTracker.findRemoveDead` runs before dispatching synthesized events so `continues` is `true` for every event except the final event in the resync batch (whether a synthesized `CreateEvent`/`ModEvent` or the last `DeleteEvent`).
  - Live watch events always have `continues: false`.
- If adding a new `Event` implementation, update `setEventContinues` (which panics on unhandled types) and `resourceTracker.recordEvent` as appropriate.

### Watch Lifecycle, Reconnects, and Resyncs
- `resourceTracker` is accessed exclusively from the `Run` goroutine (no internal locking).
- Watch stream closure (`ErrResultsClosed`) updates the watch `ResourceVersion` to the last seen object version and reconnects with `retry.DefaultBackoff()`. Backoff resets if the previous watch ran longer than `backoffResetThreshold` (1 hour).
- `Watch()` startup errors:
  - HTTP 410 (`apierrors.APIStatus` with `Code == http.StatusGone`): triggers `resync()`, sleeps backoff, and retries `Watch()`.
  - `net.OpError` (checked via `errors.AsType`): retries after backoff.
  - All other errors: returned immediately from `Run`.
- Inline `watch.Error` events carrying `*metav1.Status` with `Code == http.StatusGone` stop the watch, drain `ResultChan()`, and trigger `resync()`.
- Whenever stopping a watch early (`ctx.Done()` or `errVersionGone`), always call `resWatch.Stop()` and drain `resCh` to avoid leaking `client-go` watcher goroutines.

### Pod Readiness, Pointer Safety, and Resync Equality
- `CreatePod.IsReady()` and `ModPod.IsReady()` delegate to `podIsReady`: returns `true` only when `Status.Phase == PodRunning`, `DeletionTimestamp == nil`, and `Status.Conditions` contains `PodReady` with `ConditionTrue`.
- `itemsToPtrs` converts `List` item slices into `[]*V` by indexing `&items[i]` rather than taking the address of a copied range value variable.
- `semanticEqualIgnoreRV` (a copy of `apiequality.Semantic` with a custom `metav1.ObjectMeta` comparator ignoring `ResourceVersion`) is used by default during resync to suppress spurious `ModEvent` emissions; callers can override it via `EqualFunc`.

## Code Style & Conventions

### Scope & Cleanliness

- **Change only what the task requires.** No drive-by cleanups, reformatting, or unrelated refactors in a focused PR, even when the edit is an improvement. Land those separately. If you notice something worth fixing outside the scope, leave it alone or call it out; don't silently rewrite it.
- **Strict file and function lengths:** keep non-test files under ~400 lines and functions under 60 lines (excluding large struct literals).
- **Keep lines under 100 columns.**
- **Give error (and similar) variables unique names when several share a scope** or live in an outer scope (e.g., `initErr`, `watchStartErr`, `resyncErr`): distinct names make an unused error a compile error rather than a silently shadowed one. Restrict the short name `err` to a single `if` block or the innermost scope.

### Go Idioms

- **Don't assign to a blank variable** (`_ = f()`) to discard a return.
- **Use stdlib helpers instead of hand-rolling.** Build URLs and paths with `url.URL.JoinPath` / `url.JoinPath`, and use `strings.Cut`/`CutPrefix`/`CutSuffix`/`CutLast` over `strings.Index` et al.
- **Pass and store values, not pointers, when copies are cheap and nothing mutates them.**
- **Types implementing `fmt.Stringer` don't need an explicit `.String()`** in `fmt.Errorf`/`fmt.Printf`: use `%v` (`go vet` rejects `%s`/`%q` on non-string types).
- **Compare against a zero-value literal, not a throwaway variable.**
- **Search for an existing helper before writing one**, and inline trivial helpers (a single map lookup with a default or a one-use constant doesn't earn a name).
- **Wrap errors with `%w` and name the failed step**, so each code path reads apart: `fmt.Errorf("failed to start watch: %w", watchStartErr)`.
- **Prefer an enum or an explicit field to a bare `bool` parameter** or to a sentinel value.
- **Don't add unused API surface.** No methods, functions, or exported symbols without a caller; minimal package surface beats symmetry for its own sake.
- **Avoid exported mutable package vars as test seams.** Prefer an unexported field (with a `const` default) that tests set after construction.
- **Prefer `go -C <dir>` and `go tool -C <dir>` over subshell `cd` chains**, which also lets commands match prefix-based allow-lists.
- **Make error and test-failure messages say that something failed.** Prefix with `failed to …`, `invalid …`, etc., never a bare description, and include the index and value when parsing slices.
- **Pre-allocate fixed-length slices with `make([]T, len)` and index directly** instead of `append`, and avoid extra copies like `slices.Concat` in loops. A loop that filters or deduplicates keeps `append`.
- **Avoid quadratic membership checks.** Use a map or sort + `slices.BinarySearch` instead of `slices.Contains` in a loop.

### Naming & Package Organization

- **No cryptic abbreviations.** Name variables for what they hold.
- **Don't export what doesn't need exporting.**
- **Name structs for their contents.** A struct carrying live objects rather than plain scalar config is `…Params`, not `…Config`.

### Import Aliases

Import these Kubernetes packages under these standard aliases:

| Package | Alias | Why |
|---|---|---|
| `k8s.io/api/<group>/<version>` | `<group><version>` (`corev1`, `appsv1`) | Kubernetes convention |
| `k8s.io/apimachinery/pkg/apis/meta/v1` | `metav1` | Kubernetes convention |
| `k8s.io/apimachinery/pkg/api/errors` | `apierrors` | Kubernetes convention |

### Doc Comments (godoc)

- **Wrap references to types, packages, and symbols in `[]`** so `go doc -http` renders cross-links, e.g., `[Watcher]`, `[corev1.Pod]`, `[metav1.ListOptions]`.
- **Document the interface contract a method satisfies**, e.g., that a method implements `[PodEvent]` or `[Event]`.
- **Mind comment line-wrapping.** Don't leave one or two orphan words on a line; start a new sentence on its own line when it reads awkwardly.
- **Document every exported symbol**, and fix or delete comments a change makes stale.
- **Comment the why, not the what.** Don't restate a name or type, don't enumerate things that will go stale, and don't point at "the other implementation".
- **Keep a TODO out of the doc sentence**: put it after a blank `//` line.

## Verification & CI Checks

Run all checks that CI enforces (see `.github/workflows/go.yml`) before finishing changes:

```sh
# 1. Formatting (must produce no output)
gofmt -l $(find . -name '*.go')

# 2. Vet & Go fix
go vet ./...
go fix ./...

# 3. Staticcheck
go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...

# 4. Tests (run twice to catch flakiness)
go test -v -count 2 ./...

# 5. Race detector tests
go test -race -v -count 2 ./...
```

## Testing & Maintenance Guidelines

- **Table-driven tests** for multiple input/output cases; they isolate cases and scope `err`.
- **Don't write tests that can never fail** (e.g., comparing a type's zero values).
- **Test internals in the same package** (`package k8swatcher`) unless specifically exercising the exported API.
- **Failure reporting:** `panic` on invalid *test setup* (a test bug); `t.Fatal` when a test can't continue; `t.Error` otherwise.
- **Accept `testing.TB` in test helpers** instead of `*testing.T`, and don't mark a helper that holds most of a test's assertions with `t.Helper()` (it hides which assertion failed).
- **Call `t.Parallel()`** in blocking tests.
- **Never sleep on the wall clock.** Use `testing/synctest` for timers and concurrency, and the Kubernetes watch API instead of polling loops.
- **No `TestMain` or package-level setup.** Build fixtures in per-test helpers that register `t.Cleanup`, and use `t.Context()`.
- **Compare structs with `cmp.Diff`** from `github.com/google/go-cmp` where available.
- **Keep tests hermetic** without requiring a live Kubernetes cluster; use `k8s.io/client-go/kubernetes/fake`, `watch.NewRaceFreeFake()`, `watch.NewFakeWithChanSize(...)`, or the `dummyPods` / `fakeCoreK8sClient` test doubles in `k8s_pod_watcher_test.go`.
- Pass `log.New(t.Output(), "", 0)` as `Logger` in tests so watcher logs route through `testing.TB.Output()`.
- In `.github/workflows/`, pin GitHub Actions to full commit SHAs with a trailing version comment (e.g., `# v5`).
