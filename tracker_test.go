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
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestTrackerCreateDelete(t *testing.T) {
	type podInfo struct {
		name, ip string
		labels   map[string]string
		ready    bool
		phase    corev1.PodPhase
	}
	for _, tbl := range []struct {
		name         string
		pods         []podInfo
		surviving    []string
		expectedDead map[string]struct{}
	}{
		{
			name: "one_ready",
			pods: []podInfo{{
				name: "foobar", ip: "10.42.42.42",
				labels: map[string]string{"app": "fimbat"},
				ready:  true, phase: corev1.PodRunning,
			}},
			surviving:    []string{"foobar"},
			expectedDead: map[string]struct{}{},
		},
		{
			name: "two_ready",
			pods: []podInfo{
				{
					name: "foobar", ip: "10.42.42.42",
					labels: map[string]string{"app": "fimbat"},
					ready:  true, phase: corev1.PodRunning,
				},
				{
					name: "foobar2", ip: "10.42.43.41",
					labels: map[string]string{"app": "fimbat"},
					ready:  true, phase: corev1.PodRunning,
				},
			},
			surviving:    []string{"foobar"},
			expectedDead: map[string]struct{}{"foobar2": {}},
		},
		{
			name: "two_not_ready",
			pods: []podInfo{
				{
					name: "foobar", ip: "10.42.42.42",
					labels: map[string]string{"app": "fimbat"},
					ready:  false, phase: corev1.PodRunning,
				},
				{
					name: "foobar2", ip: "10.42.43.41",
					labels: map[string]string{"app": "fimbat"},
					ready:  false, phase: corev1.PodRunning,
				},
			},
			surviving:    []string{"foobar"},
			expectedDead: map[string]struct{}{"foobar2": {}},
		},
	} {
		t.Run(tbl.name, func(t *testing.T) {
			tracker := resourceTracker[*corev1.Pod]{
				lastStatus: map[string]*corev1.Pod{},
			}
			expectedDead := make(map[string]*corev1.Pod, len(tbl.expectedDead))
			for _, pi := range tbl.pods {
				pod := genPod(pi.name, pi.ip, pi.labels, pi.ready, pi.phase)
				ce := CreateEvent[*corev1.Pod]{
					name: pi.name,
					rv:   ResourceVersion("fizzle"),
					Def:  pod,
				}
				tracker.recordEvent(&ce)
				if _, isDead := tbl.expectedDead[pi.name]; isDead {
					expectedDead[pi.name] = pod
				}
			}

			deadPods := tracker.findRemoveDead(tbl.surviving)
			if diff := cmp.Diff(expectedDead, deadPods); diff != "" {
				t.Errorf("failed dead-pod match (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTrackerSynthesizeConfigMap(t *testing.T) {
	initial := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "cfg",
			Namespace:       defaultNamespace,
			ResourceVersion: "10",
		},
		Data: map[string]string{"key": "val1"},
	}

	tracker := resourceTracker[*corev1.ConfigMap]{
		lastStatus: map[string]*corev1.ConfigMap{},
	}
	tracker.recordEvent(&CreateEvent[*corev1.ConfigMap]{
		name: "cfg",
		rv:   "10",
		Def:  initial,
	})

	// ResourceVersion-only bump must not emit a ModEvent.
	rvOnly := initial.DeepCopy()
	rvOnly.ResourceVersion = "11"
	if ev := tracker.synthesizeEvent(rvOnly, "11"); ev != nil {
		t.Fatalf("failed no-op suppression on RV-only change: got %#v", ev)
	}

	// Data change must emit a ModEvent with PrevDef set to the cached object.
	updated := rvOnly.DeepCopy()
	updated.ResourceVersion = "12"
	updated.Data["key"] = "val2"
	ev := tracker.synthesizeEvent(updated, "99")
	modEv, ok := ev.(*ModEvent[*corev1.ConfigMap])
	if !ok {
		t.Fatalf("expected *ModEvent, got %T", ev)
	}
	if modEv.ResourceVersion() != "12" {
		t.Errorf("unexpected ResourceVersion: got %q, want %q", modEv.ResourceVersion(), "12")
	}
	if diff := cmp.Diff(rvOnly, modEv.PrevDef); diff != "" {
		t.Errorf("failed PrevDef match (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(updated, modEv.Def); diff != "" {
		t.Errorf("failed Def match (-want +got):\n%s", diff)
	}

	// Empty object ResourceVersion falls back to listRV.
	newCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cfg2", Namespace: defaultNamespace},
		Data:       map[string]string{"a": "b"},
	}
	createEv, ok := tracker.synthesizeEvent(newCM, "77").(*CreateEvent[*corev1.ConfigMap])
	if !ok {
		t.Fatalf("expected *CreateEvent, got %T", ev)
	}
	if createEv.ResourceVersion() != "77" {
		t.Errorf("unexpected fallback ResourceVersion: got %q, want %q",
			createEv.ResourceVersion(), "77")
	}
}

func TestTrackerSynthesizePVCSemanticQuantity(t *testing.T) {
	pvc1 := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "vol",
			Namespace:       defaultNamespace,
			ResourceVersion: "5",
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("10Gi"),
				},
			},
		},
	}

	tracker := resourceTracker[*corev1.PersistentVolumeClaim]{
		lastStatus: map[string]*corev1.PersistentVolumeClaim{},
	}
	tracker.recordEvent(&CreateEvent[*corev1.PersistentVolumeClaim]{
		name: "vol",
		rv:   "5",
		Def:  pvc1,
	})

	// Semantically identical quantity with different formatting must not emit ModEvent.
	pvc2 := pvc1.DeepCopy()
	pvc2.ResourceVersion = "6"
	pvc2.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("10737418240")
	if ev := tracker.synthesizeEvent(pvc2, "6"); ev != nil {
		t.Fatalf("failed semantic quantity equality: got %#v", ev)
	}

	// Custom equalFn overrides default comparison.
	customTracker := resourceTracker[*corev1.PersistentVolumeClaim]{
		lastStatus: map[string]*corev1.PersistentVolumeClaim{"vol": pvc1},
		equalFn:    func(_, _ *corev1.PersistentVolumeClaim) bool { return false },
	}
	if ev := customTracker.synthesizeEvent(pvc2, "6"); ev == nil {
		t.Fatal("expected ModEvent from custom equalFn returning false")
	}
}
