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
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

func TestWatcherPrevDefAndResyncContinues(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cm1 := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cm-keep", ResourceVersion: "1"},
		Data:       map[string]string{"v": "1"},
	}
	cm2 := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cm-die", ResourceVersion: "1"},
		Data:       map[string]string{"v": "1"},
	}
	cmFiltered := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cm-filtered", ResourceVersion: "1"},
		Data:       map[string]string{"skip": "true"},
	}

	cm1Updated := cm1.DeepCopy()
	cm1Updated.ResourceVersion = "2"
	cm1Updated.Data["v"] = "2"

	cmFilteredMod := cmFiltered.DeepCopy()
	cmFilteredMod.ResourceVersion = "3"
	cmFilteredMod.Data["skip"] = "false"

	cm1Resynced := cm1Updated.DeepCopy()
	cm1Resynced.ResourceVersion = "4"
	cm1Resynced.Data["v"] = "3"

	cm3New := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cm-new", ResourceVersion: "4"},
		Data:       map[string]string{"v": "1"},
	}

	fw1 := watch.NewFakeWithChanSize(3, false)
	fw1.Modify(cm1Updated)
	fw1.Modify(cmFilteredMod)
	fw1.Stop()

	fw2 := watch.NewFakeWithChanSize(1, false)
	fw2.Delete(cmFilteredMod)
	fw2.Stop()

	listCalls := 0
	watchCalls := 0
	lw := ListerWatcherFuncs[*corev1.ConfigMap]{
		ListFunc: func(
			_ context.Context, _ metav1.ListOptions,
		) ([]*corev1.ConfigMap, ResourceVersion, error) {
			listCalls++
			if listCalls == 1 {
				return []*corev1.ConfigMap{cm1, cm2, cmFiltered}, "1", nil
			}
			return []*corev1.ConfigMap{cm1Resynced, cm3New}, "4", nil
		},
		WatchFunc: func(
			_ context.Context, _ metav1.ListOptions,
		) (watch.Interface, error) {
			watchCalls++
			switch watchCalls {
			case 1:
				return fw1, nil
			case 2:
				return nil, goneErr{}
			default:
				return fw2, nil
			}
		},
	}

	var events []Event[*corev1.ConfigMap]
	// Second callback verifies concurrent delivery across callbacks and
	// sequential delivery within each callback under -race.
	var events2 []Event[*corev1.ConfigMap]
	var wg sync.WaitGroup
	wg.Add(2)
	var once1, once2 sync.Once

	opts := WatcherOptions[*corev1.ConfigMap]{
		Logger: log.New(t.Output(), "", 0),
		InitialFilter: func(cm *corev1.ConfigMap) bool {
			return cm.Data["skip"] != "true"
		},
	}
	w := NewWatcher(
		lw,
		opts,
		func(_ context.Context, ev Event[*corev1.ConfigMap]) {
			events = append(events, ev)
			if len(events) >= 9 {
				once1.Do(wg.Done)
			}
		},
		func(_ context.Context, ev Event[*corev1.ConfigMap]) {
			events2 = append(events2, ev)
			if len(events2) >= 9 {
				once2.Do(wg.Done)
			}
		},
	)

	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Run(ctx)
	}()

	wg.Wait()
	cancel()
	if runErr := <-errCh; runErr != nil {
		t.Fatalf("failed Watcher.Run: %v", runErr)
	}

	expected := []Event[*corev1.ConfigMap]{
		&CreateEvent[*corev1.ConfigMap]{name: "cm-keep", rv: "1", Def: cm1, continues: true},
		&CreateEvent[*corev1.ConfigMap]{name: "cm-die", rv: "1", Def: cm2, continues: true},
		&InitialListComplete{rv: "1"},
		&ModEvent[*corev1.ConfigMap]{
			name: "cm-keep", rv: "2", Def: cm1Updated, PrevDef: cm1, continues: false,
		},
		&ModEvent[*corev1.ConfigMap]{
			name: "cm-filtered", rv: "3", Def: cmFilteredMod, PrevDef: nil, continues: false,
		},
		// Resync batch: cm-keep mod (continues: true), cm-new create (continues: true),
		// cm-die delete (continues: true), cm-filtered delete (continues: false) - order of
		// map iteration for deletes varies, so check count and properties below.
	}

	if len(events) < 9 {
		t.Fatalf("expected at least 9 events, got %d", len(events))
	}
	cmpOpts := cmp.AllowUnexported(
		CreateEvent[*corev1.ConfigMap]{},
		ModEvent[*corev1.ConfigMap]{},
		DeleteEvent[*corev1.ConfigMap]{},
		InitialListComplete{},
	)
	if diff := cmp.Diff(expected, events[:5], cmpOpts); diff != "" {
		t.Errorf("failed prefix events match (-want +got):\n%s", diff)
	}

	// Verify resync batch (events[5:9]) has Continues()==true on first 3 and false on 4th.
	for i := 5; i < 8; i++ {
		if !events[i].Continues() {
			t.Errorf("resync event %d (%T %q) had Continues()=false, want true",
				i, events[i], events[i].Name())
		}
	}
	if events[8].Continues() {
		t.Errorf("final resync event 8 (%T %q) had Continues()=true, want false",
			events[8], events[8].Name())
	}
	if len(events2) != len(events) {
		t.Errorf("callback 2 received %d events, want %d", len(events2), len(events))
	}
}

type forbiddenErr struct{}

func (forbiddenErr) Error() string { return "forbidden" }
func (forbiddenErr) Status() metav1.Status {
	return metav1.Status{Code: http.StatusForbidden, Reason: metav1.StatusReasonForbidden}
}

func TestWatcherStartupErrors(t *testing.T) {
	t.Parallel()
	t.Run("fatal_api_status", func(t *testing.T) {
		lw := ListerWatcherFuncs[*corev1.ConfigMap]{
			ListFunc: func(
				_ context.Context, _ metav1.ListOptions,
			) ([]*corev1.ConfigMap, ResourceVersion, error) {
				return nil, "1", nil
			},
			WatchFunc: func(
				_ context.Context, _ metav1.ListOptions,
			) (watch.Interface, error) {
				return nil, forbiddenErr{}
			},
		}
		w := NewWatcher(lw, WatcherOptions[*corev1.ConfigMap]{})
		err := w.Run(t.Context())
		if err == nil || !strings.Contains(err.Error(), "403") {
			t.Fatalf("expected 403 startup error, got %v", err)
		}
	})

	t.Run("net_op_error_retries_then_cancels", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		watchCalls := 0
		lw := ListerWatcherFuncs[*corev1.ConfigMap]{
			ListFunc: func(
				_ context.Context, _ metav1.ListOptions,
			) ([]*corev1.ConfigMap, ResourceVersion, error) {
				return nil, "1", nil
			},
			WatchFunc: func(
				_ context.Context, _ metav1.ListOptions,
			) (watch.Interface, error) {
				watchCalls++
				if watchCalls == 1 {
					return nil, &net.OpError{Op: "dial", Err: errors.New("refused")}
				}
				cancel()
				return nil, &net.OpError{Op: "dial", Err: errors.New("canceled")}
			},
		}
		w := NewWatcher(lw, WatcherOptions[*corev1.ConfigMap]{})
		if err := w.Run(ctx); err != nil {
			t.Fatalf("expected nil on context cancel, got %v", err)
		}
		if watchCalls < 2 {
			t.Errorf("expected retry after net.OpError, got %d Watch calls", watchCalls)
		}
	})
}
