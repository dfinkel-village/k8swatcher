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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ResourceVersion is the version string associated with a Kubernetes object or
// list. Kubernetes documents that it is only valid to compare for equality, not
// for ordering.
type ResourceVersion string

// Event is the interface implemented by all resource lifecycle events delivered
// by [Watcher].
type Event[T metav1.Object] interface {
	// Name returns the resource's metadata name, or an empty string for
	// non-resource-specific events such as [InitialListComplete].
	Name() string
	// ResourceVersion returns the Kubernetes resource version associated with
	// this event.
	ResourceVersion() ResourceVersion
	// Continues reports whether subsequent events from the same initial list
	// or resync snapshot will follow with the same ResourceVersion.
	Continues() bool
}

// ResourceEventCallback handles resource lifecycle events delivered by [Watcher].
// The context is the one passed to [Watcher.Run].
type ResourceEventCallback[T metav1.Object] func(context.Context, Event[T])

// CreateEvent indicates that a resource was observed during the initial list,
// added via watch, or discovered during a resync.
type CreateEvent[T metav1.Object] struct {
	name string
	rv   ResourceVersion
	// Def is the newly observed resource definition.
	Def       T
	continues bool
}

// Name implements [Event].
func (c *CreateEvent[T]) Name() string { return c.name }

// ResourceVersion implements [Event].
func (c *CreateEvent[T]) ResourceVersion() ResourceVersion { return c.rv }

// Continues implements [Event].
func (c *CreateEvent[T]) Continues() bool { return c.continues }

// ModEvent indicates that a resource's metadata, spec, status, or data changed.
type ModEvent[T metav1.Object] struct {
	name string
	rv   ResourceVersion
	// Def is the updated resource definition.
	Def T
	// PrevDef is the last-seen cached definition prior to this modification,
	// or the zero value of T if the resource was not previously tracked
	// (for example, if it was excluded by [WatcherOptions.InitialFilter]).
	PrevDef   T
	continues bool
}

// Name implements [Event].
func (m *ModEvent[T]) Name() string { return m.name }

// ResourceVersion implements [Event].
func (m *ModEvent[T]) ResourceVersion() ResourceVersion { return m.rv }

// Continues implements [Event].
func (m *ModEvent[T]) Continues() bool { return m.continues }

// DeleteEvent indicates that a resource was deleted or disappeared during a resync.
type DeleteEvent[T metav1.Object] struct {
	name string
	rv   ResourceVersion
	// PrevDef is the last-seen cached definition prior to deletion, or the
	// zero value of T if the resource was not previously tracked.
	PrevDef   T
	continues bool
}

// Name implements [Event].
func (d *DeleteEvent[T]) Name() string { return d.name }

// ResourceVersion implements [Event].
func (d *DeleteEvent[T]) ResourceVersion() ResourceVersion { return d.rv }

// Continues implements [Event].
func (d *DeleteEvent[T]) Continues() bool { return d.continues }

// InitialListComplete is a synthetic event indicating that the initial list of
// resources matching the configured selector is complete and all preceding
// create-event callbacks have finished.
type InitialListComplete struct {
	rv ResourceVersion
}

// Name implements [Event] and returns an empty string because this event does
// not represent a single resource.
func (i *InitialListComplete) Name() string { return "" }

// PodName implements [PodEvent] and returns an empty string because this event
// does not represent a single pod.
func (i *InitialListComplete) PodName() string { return "" }

// ResourceVersion implements [Event] and [PodEvent] and returns the resource
// version of the initial list.
func (i *InitialListComplete) ResourceVersion() ResourceVersion { return i.rv }

// Continues implements [Event] and [PodEvent].
// It always returns false because this event terminates the initial state dump.
func (i *InitialListComplete) Continues() bool { return false }

func setEventContinues[T metav1.Object](ev Event[T], continues bool) {
	switch pe := ev.(type) {
	case *CreateEvent[T]:
		pe.continues = continues
	case *ModEvent[T]:
		pe.continues = continues
	case *DeleteEvent[T]:
		pe.continues = continues
	default:
		panic(fmt.Errorf("unhandled event type %T", ev))
	}
}
