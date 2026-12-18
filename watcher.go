//   Copyright 2020 Vimeo
//   Copyright 2026 VillageSQL Contributors
//
//   Licensed under the Apache License, Version 2.0 (the "License");
//   you may not use this file except in compliance with the License.
//   You may obtain a copy of the License at
//
//       http://www.apache.org/licenses/LICENSE-2.0
//
//   Unless required by applicable law or agreed to in writing, software
//   distributed under the License is distributed on an "AS IS" BASIS,
//   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//   See the License for the specific language governing permissions and
//   limitations under the License.

package k8swatcher

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	retry "github.com/vimeo/go-retry"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

// Logger implementations resemble the standard library logger interface.
type Logger interface {
	Printf(string, ...any)
}

// ErrResultsClosed indicates that a watch stream terminated because its
// results channel was closed by the server or client.
var ErrResultsClosed = errors.New("k8s result channel closed")

var errVersionGone = errors.New("k8s GONE status; resync required")

const backoffResetThreshold = time.Hour

// ListerWatcher abstracts Kubernetes List and Watch operations for resource
// type T.
type ListerWatcher[T metav1.Object] interface {
	List(ctx context.Context, opts metav1.ListOptions) ([]T, ResourceVersion, error)
	Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error)
}

// ListerWatcherFuncs adapts standalone List and Watch functions into a
// [ListerWatcher].
type ListerWatcherFuncs[T metav1.Object] struct {
	// ListFunc performs the List call for resources matching opts.
	ListFunc func(ctx context.Context, opts metav1.ListOptions) ([]T, ResourceVersion, error)
	// WatchFunc starts a Watch stream for resources matching opts.
	WatchFunc func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error)
}

// List implements [ListerWatcher].
func (f ListerWatcherFuncs[T]) List(
	ctx context.Context, opts metav1.ListOptions,
) ([]T, ResourceVersion, error) {
	return f.ListFunc(ctx, opts)
}

// Watch implements [ListerWatcher].
func (f ListerWatcherFuncs[T]) Watch(
	ctx context.Context, opts metav1.ListOptions,
) (watch.Interface, error) {
	return f.WatchFunc(ctx, opts)
}

func itemsToPtrs[V any](items []V) []*V {
	out := make([]*V, len(items))
	for i := range items {
		out[i] = &items[i]
	}
	return out
}

// WatcherOptions configures a [Watcher].
type WatcherOptions[T metav1.Object] struct {
	// ListOptions specifies the Kubernetes [metav1.ListOptions] (such as
	// LabelSelector or FieldSelector) passed to List and Watch requests.
	ListOptions metav1.ListOptions

	// Logger is used for diagnostic logging if non-nil.
	Logger Logger

	// InitialFilter, if non-nil, filters objects returned by the initial List.
	// Objects for which InitialFilter returns false are omitted from initial
	// [CreateEvent] delivery and tracker state.
	InitialFilter func(T) bool

	// EqualFunc, if non-nil, compares previously tracked and newly listed objects
	// during resync to suppress no-op [ModEvent] emissions. When nil, defaults to
	// Kubernetes semantic equality ignoring [metav1.ObjectMeta.ResourceVersion].
	EqualFunc func(oldObj, newObj T) bool
}

// Watcher watches a Kubernetes resource type T, handling initial listing,
// reconnections with exponential backoff, HTTP 410 resynchronization, and
// per-callback sequential event delivery.
type Watcher[T metav1.Object] struct {
	lw            ListerWatcher[T]
	listOpts      metav1.ListOptions
	initialFilter func(T) bool
	cbs           []ResourceEventCallback[T]
	tracker       resourceTracker[T]
	logger        Logger
}

// NewWatcher constructs a [Watcher] for resource type T.
// Each callback in cbs executes in its own goroutine with sequential delivery
// guarantees after the synchronous initial list completes.
func NewWatcher[T metav1.Object](
	lw ListerWatcher[T], opts WatcherOptions[T], cbs ...ResourceEventCallback[T],
) *Watcher[T] {
	return &Watcher[T]{
		lw:            lw,
		listOpts:      opts.ListOptions,
		initialFilter: opts.InitialFilter,
		cbs:           cbs,
		tracker: resourceTracker[T]{
			lastStatus: map[string]T{},
			equalFn:    opts.EqualFunc,
		},
		logger: opts.Logger,
	}
}

func (w *Watcher[T]) logf(format string, args ...any) {
	if w.logger == nil {
		return
	}
	w.logger.Printf(format, args...)
}

func (w *Watcher[T]) initialList(ctx context.Context) (int, ResourceVersion, error) {
	items, rv, initListErr := w.lw.List(ctx, w.listOpts)
	if initListErr != nil {
		return -1, "", fmt.Errorf("failed initial resource listing: %w", initListErr)
	}
	for _, obj := range items {
		if w.initialFilter != nil && !w.initialFilter(obj) {
			continue
		}
		ev := CreateEvent[T]{
			name:      obj.GetName(),
			rv:        rv,
			Def:       obj,
			continues: true,
		}
		w.tracker.recordEvent(&ev)
		for _, cb := range w.cbs {
			cb(ctx, &ev)
		}
	}
	completeEv := &InitialListComplete{rv: rv}
	for _, cb := range w.cbs {
		cb(ctx, completeEv)
	}
	return len(items), rv, nil
}

func (w *Watcher[T]) resync(
	ctx context.Context, cbChans []chan<- Event[T],
) (ResourceVersion, error) {
	items, rv, listErr := w.lw.List(ctx, w.listOpts)
	if listErr != nil {
		return "", fmt.Errorf("failed resource listing during resync: %w", listErr)
	}
	names := make([]string, len(items))
	synthEvents := make([]Event[T], 0, len(items))
	for i, obj := range items {
		names[i] = obj.GetName()
		if ev := w.tracker.synthesizeEvent(obj, rv); ev != nil {
			synthEvents = append(synthEvents, ev)
		}
	}

	// Compute dead resources after synthesizing add/mod events so we know
	// whether any DeleteEvent will follow when setting Continues().
	dead := w.tracker.findRemoveDead(names)
	for i, ev := range synthEvents {
		setEventContinues[T](ev, len(dead) > 0 || i < len(synthEvents)-1)
		for _, ch := range cbChans {
			ch <- ev
		}
	}

	sent := 0
	for name, prevDef := range dead {
		sent++
		delEv := &DeleteEvent[T]{
			name:      name,
			rv:        rv,
			PrevDef:   prevDef,
			continues: sent < len(dead),
		}
		for _, ch := range cbChans {
			ch <- delEv
		}
	}
	return rv, nil
}

// Run starts the watcher loop. It emits [CreateEvent]s for existing resources
// and an [InitialListComplete] event synchronously in-band at startup, then
// dispatches subsequent watch and resync events to per-callback goroutines
// until ctx is canceled or a fatal error occurs.
func (w *Watcher[T]) Run(ctx context.Context) error {
	nitems, version, initErr := w.initialList(ctx)
	if initErr != nil {
		return initErr
	}

	cbChans := make([]chan<- Event[T], len(w.cbs))
	var wg sync.WaitGroup
	wg.Add(len(w.cbs))
	for i, cb := range w.cbs {
		ch := make(chan Event[T], 2*nitems+32)
		cbChans[i] = ch
		go w.cbRunner(ctx, cb, &wg, ch)
	}
	defer wg.Wait()
	defer func() {
		for _, ch := range cbChans {
			close(ch)
		}
	}()

	return w.runLoop(ctx, version, cbChans)
}

func (w *Watcher[T]) runLoop(
	ctx context.Context, version ResourceVersion, cbChans []chan<- Event[T],
) error {
	backoff := retry.DefaultBackoff()
	lastWatchStart := time.Now()
	for {
		watchOpt := w.listOpts
		watchOpt.ResourceVersion = string(version)
		resWatch, watchStartErr := w.lw.Watch(ctx, watchOpt)
		if watchStartErr != nil {
			done, newVer, handleErr := w.handleWatchStartErr(
				ctx, watchStartErr, &backoff, version, cbChans,
			)
			if handleErr != nil {
				return handleErr
			}
			if done {
				return nil
			}
			version = newVer
			continue
		}

		rv, watchErr := w.watch(ctx, resWatch, version, cbChans)
		switch watchErr {
		case ErrResultsClosed:
			version = rv
		case errVersionGone:
			newVer, resyncDone := w.tryResync(ctx, &backoff, version, cbChans)
			if resyncDone {
				return nil
			}
			version = newVer
		default:
			return watchErr
		}

		if time.Since(lastWatchStart) > backoffResetThreshold {
			backoff.Reset()
		}
		if sleepBackoff(ctx, &backoff) {
			return nil
		}
		lastWatchStart = time.Now()
	}
}

func (w *Watcher[T]) handleWatchStartErr(
	ctx context.Context,
	watchStartErr error,
	backoff *retry.Backoff,
	version ResourceVersion,
	cbChans []chan<- Event[T],
) (bool, ResourceVersion, error) {
	if apiStatus, ok := errors.AsType[interface {
		error
		apierrors.APIStatus
	}](watchStartErr); ok {
		if apiStatus.Status().Code != http.StatusGone {
			return false, version, fmt.Errorf(
				"failed to startup watcher with status code %d: %w",
				apiStatus.Status().Code, watchStartErr,
			)
		}
		newVer, done := w.tryResync(ctx, backoff, version, cbChans)
		if done {
			return true, version, nil
		}
		if sleepBackoff(ctx, backoff) {
			return true, version, nil
		}
		return false, newVer, nil
	}
	if _, ok := errors.AsType[*net.OpError](watchStartErr); ok {
		if sleepBackoff(ctx, backoff) {
			return true, version, nil
		}
		return false, version, nil
	}
	return false, version, fmt.Errorf("failed to startup watcher: %w", watchStartErr)
}

func (w *Watcher[T]) tryResync(
	ctx context.Context,
	backoff *retry.Backoff,
	version ResourceVersion,
	cbChans []chan<- Event[T],
) (ResourceVersion, bool) {
	for {
		newVer, resyncErr := w.resync(ctx, cbChans)
		if resyncErr == nil {
			w.logf("resync succeeded; new version: %q (old %q)", newVer, version)
			return newVer, false
		}
		w.logf("resync failed: %s", resyncErr)
		if sleepBackoff(ctx, backoff) {
			return version, true
		}
	}
}

func sleepBackoff(ctx context.Context, backoff *retry.Backoff) bool {
	timer := time.NewTimer(backoff.Next())
	select {
	case <-ctx.Done():
		if !timer.Stop() {
			<-timer.C
		}
		return true
	case <-timer.C:
		return false
	}
}

func (w *Watcher[T]) cbRunner(
	ctx context.Context, cb ResourceEventCallback[T], wg *sync.WaitGroup, ch <-chan Event[T],
) {
	defer wg.Done()
	for ev := range ch {
		cb(ctx, ev)
	}
}

func errorEventIsGone(ev watch.Event) bool {
	errObj, isStatus := ev.Object.(*metav1.Status)
	if !isStatus {
		return false
	}
	return errObj.Code == http.StatusGone
}

func (w *Watcher[T]) watch(
	ctx context.Context,
	resWatch watch.Interface,
	rv ResourceVersion,
	cbChans []chan<- Event[T],
) (ResourceVersion, error) {
	lastRV := rv
	resCh := resWatch.ResultChan()
	for {
		select {
		case <-ctx.Done():
			resWatch.Stop()
			for range resCh {
			}
			return lastRV, nil
		case ev, ok := <-resCh:
			if !ok {
				return lastRV, ErrResultsClosed
			}
			obj, isObj := ev.Object.(T)
			if !isObj {
				if ev.Type == watch.Error {
					w.logf("received error event: %v", ev)
					if errorEventIsGone(ev) {
						resWatch.Stop()
						for range resCh {
						}
						return lastRV, errVersionGone
					}
				}
				continue
			}
			clientEvent, nextRV := w.buildWatchEvent(ev, obj)
			lastRV = nextRV
			if clientEvent == nil {
				continue
			}
			w.tracker.recordEvent(clientEvent)
			for _, ch := range cbChans {
				ch <- clientEvent
			}
		}
	}
}

func (w *Watcher[T]) buildWatchEvent(ev watch.Event, obj T) (Event[T], ResourceVersion) {
	rv := ResourceVersion(obj.GetResourceVersion())
	name := obj.GetName()
	switch ev.Type {
	case watch.Added:
		return &CreateEvent[T]{name: name, rv: rv, Def: obj}, rv
	case watch.Modified:
		prev, _ := w.tracker.get(name)
		return &ModEvent[T]{name: name, rv: rv, Def: obj, PrevDef: prev}, rv
	case watch.Deleted:
		prev, _ := w.tracker.get(name)
		return &DeleteEvent[T]{name: name, rv: rv, PrevDef: prev}, rv
	case watch.Bookmark:
		return nil, rv
	case watch.Error:
		w.logf("received error event: %v", ev)
		return nil, rv
	default:
		return nil, rv
	}
}
