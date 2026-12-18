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
	"fmt"
	"net"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
)

// PodEvent is the interface implemented by all pod lifecycle events delivered
// by [PodWatcher].
type PodEvent interface {
	// PodName returns the pod's metadata name, or an empty string for
	// [InitialListComplete].
	PodName() string
	// ResourceVersion returns the Kubernetes resource version associated with
	// this event.
	ResourceVersion() ResourceVersion
	// Continues reports whether subsequent events from the same initial list
	// or resync snapshot will follow with the same ResourceVersion.
	Continues() bool
}

// EventCallback handles pod lifecycle events delivered by [PodWatcher].
// The context is the one passed to [PodWatcher.Run].
type EventCallback func(context.Context, PodEvent)

func podIsReady(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func skipTerminatedPods(pod *corev1.Pod) bool {
	return pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded
}

// CreatePod indicates that a pod was observed during the initial list, added
// via watch, or discovered during a resync.
type CreatePod struct {
	name string
	rv   ResourceVersion
	// IP is the parsed PodIP, or nil if the pod does not yet have an IP.
	IP *net.IPAddr
	// Def is the newly observed pod definition.
	Def *corev1.Pod

	continues bool
}

// PodName implements [PodEvent].
func (c *CreatePod) PodName() string { return c.name }

// ResourceVersion implements [PodEvent].
func (c *CreatePod) ResourceVersion() ResourceVersion { return c.rv }

// Continues implements [PodEvent].
func (c *CreatePod) Continues() bool { return c.continues }

// IsReady reports whether Kubernetes considers this pod ready and not
// shutting down.
func (c *CreatePod) IsReady() bool { return podIsReady(c.Def) }

// ModPod indicates a change in a pod's metadata, spec, or status.
type ModPod struct {
	name string
	rv   ResourceVersion
	// IP is the parsed PodIP, or nil if the pod does not yet have an IP.
	IP *net.IPAddr
	// Def is the updated pod definition.
	Def *corev1.Pod
	// PrevDef is the last-seen cached pod definition prior to this
	// modification, or nil if the pod was not previously tracked.
	PrevDef *corev1.Pod

	continues bool
}

// PodName implements [PodEvent].
func (m *ModPod) PodName() string { return m.name }

// ResourceVersion implements [PodEvent].
func (m *ModPod) ResourceVersion() ResourceVersion { return m.rv }

// Continues implements [PodEvent].
func (m *ModPod) Continues() bool { return m.continues }

// IsReady reports whether Kubernetes considers this pod ready and not
// shutting down.
func (m *ModPod) IsReady() bool { return podIsReady(m.Def) }

// DeletePod indicates that a pod has been deleted or disappeared during a
// resync.
type DeletePod struct {
	name string
	rv   ResourceVersion
	// PrevDef is the last-seen cached pod definition prior to deletion, or
	// nil if the pod was not previously tracked.
	PrevDef *corev1.Pod

	continues bool
}

// PodName implements [PodEvent].
func (d *DeletePod) PodName() string { return d.name }

// ResourceVersion implements [PodEvent].
func (d *DeletePod) ResourceVersion() ResourceVersion { return d.rv }

// Continues implements [PodEvent].
func (d *DeletePod) Continues() bool { return d.continues }

// PodWatcherOptions configures a [PodWatcher].
type PodWatcherOptions struct {
	// ListOptions specifies the Kubernetes [metav1.ListOptions] (such as
	// LabelSelector or FieldSelector) passed to List and Watch requests.
	ListOptions metav1.ListOptions

	// Logger is used for diagnostic logging if non-nil.
	Logger Logger

	// IncludeTerminatedOnInitialList controls whether pods in the PodFailed or
	// PodSucceeded phase are emitted during the initial list. When false (the
	// default), terminated pods are skipped on the initial list. Ignored when
	// InitialFilter is non-nil.
	IncludeTerminatedOnInitialList bool

	// InitialFilter, if non-nil, overrides IncludeTerminatedOnInitialList and
	// controls which pods are emitted during the initial list.
	InitialFilter func(*corev1.Pod) bool

	// EqualFunc, if non-nil, overrides the default resync equality comparison
	// (Kubernetes semantic equality ignoring [metav1.ObjectMeta.ResourceVersion]).
	EqualFunc func(oldPod, newPod *corev1.Pod) bool
}

// PodWatcher watches Kubernetes [corev1.Pod] resources in a namespace and
// translates generic [Event] notifications into [PodEvent] callbacks.
type PodWatcher struct {
	watcher *Watcher[*corev1.Pod]
}

// PodListerWatcher returns a [ListerWatcher] for [corev1.Pod] resources in the
// given namespace.
func PodListerWatcher(
	cs kubernetes.Interface, namespace string,
) ListerWatcher[*corev1.Pod] {
	return ListerWatcherFuncs[*corev1.Pod]{
		ListFunc: func(
			ctx context.Context, opts metav1.ListOptions,
		) ([]*corev1.Pod, ResourceVersion, error) {
			list, err := cs.CoreV1().Pods(namespace).List(ctx, opts)
			if err != nil {
				return nil, "", err
			}
			return itemsToPtrs(list.Items), ResourceVersion(list.ResourceVersion), nil
		},
		WatchFunc: func(
			ctx context.Context, opts metav1.ListOptions,
		) (watch.Interface, error) {
			return cs.CoreV1().Pods(namespace).Watch(ctx, opts)
		},
	}
}

// NewPodWatcher constructs a [PodWatcher] for pods in k8sNamespace.
// Each callback in cbs executes in its own goroutine with sequential delivery
// guarantees after the synchronous initial list completes.
func NewPodWatcher(
	cs kubernetes.Interface,
	k8sNamespace string,
	opts PodWatcherOptions,
	cbs ...EventCallback,
) *PodWatcher {
	initialFilter := opts.InitialFilter
	if initialFilter == nil && !opts.IncludeTerminatedOnInitialList {
		initialFilter = skipTerminatedPods
	}

	wrappedCBs := make([]ResourceEventCallback[*corev1.Pod], len(cbs))
	for i, cb := range cbs {
		wrappedCBs[i] = wrapPodCallback(cb)
	}

	watcherOpts := WatcherOptions[*corev1.Pod]{
		ListOptions:   opts.ListOptions,
		Logger:        opts.Logger,
		InitialFilter: initialFilter,
		EqualFunc:     opts.EqualFunc,
	}
	return &PodWatcher{
		watcher: NewWatcher(PodListerWatcher(cs, k8sNamespace), watcherOpts, wrappedCBs...),
	}
}

func wrapPodCallback(cb EventCallback) ResourceEventCallback[*corev1.Pod] {
	return func(ctx context.Context, ev Event[*corev1.Pod]) {
		cb(ctx, translatePodEvent(ev))
	}
}

func translatePodEvent(ev Event[*corev1.Pod]) PodEvent {
	switch pe := ev.(type) {
	case *CreateEvent[*corev1.Pod]:
		return &CreatePod{
			name:      pe.Name(),
			rv:        pe.ResourceVersion(),
			IP:        &net.IPAddr{IP: net.ParseIP(pe.Def.Status.PodIP)},
			Def:       pe.Def,
			continues: pe.Continues(),
		}
	case *ModEvent[*corev1.Pod]:
		return &ModPod{
			name:      pe.Name(),
			rv:        pe.ResourceVersion(),
			IP:        &net.IPAddr{IP: net.ParseIP(pe.Def.Status.PodIP)},
			Def:       pe.Def,
			PrevDef:   pe.PrevDef,
			continues: pe.Continues(),
		}
	case *DeleteEvent[*corev1.Pod]:
		return &DeletePod{
			name:      pe.Name(),
			rv:        pe.ResourceVersion(),
			PrevDef:   pe.PrevDef,
			continues: pe.Continues(),
		}
	case *InitialListComplete:
		return pe
	default:
		panic(fmt.Errorf("unhandled pod event type %T", ev))
	}
}

// Run starts the pod watcher loop. It emits [CreatePod] events for existing
// pods and an [InitialListComplete] event synchronously in-band at startup,
// then dispatches subsequent watch and resync events to per-callback
// goroutines until ctx is canceled or a fatal error occurs.
func (p *PodWatcher) Run(ctx context.Context) error {
	return p.watcher.Run(ctx)
}

func (p *PodWatcher) initialPods(ctx context.Context) (int, string, error) {
	n, rv, err := p.watcher.initialList(ctx)
	return n, string(rv), err
}
