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
	"log"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	testcore "k8s.io/client-go/testing"
)

func genPVC(
	name string,
	rv string,
	labels map[string]string,
	phase corev1.PersistentVolumeClaimPhase,
	storage string,
) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		TypeMeta: metav1.TypeMeta{
			Kind:       "PersistentVolumeClaim",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       defaultNamespace,
			Labels:          labels,
			ResourceVersion: rv,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse(storage),
				},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase: phase,
		},
	}
}

func TestPVCWatcherWatchAndReconnect(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	pvcPending := genPVC("pvc-1", "1", map[string]string{"app": "db"},
		corev1.ClaimPending, "10Gi")
	pvcLost := genPVC("pvc-lost", "1", map[string]string{"app": "db"},
		corev1.ClaimLost, "5Gi")
	pvcBound := genPVC("pvc-1", "2", map[string]string{"app": "db"},
		corev1.ClaimBound, "10Gi")
	pvcAdded := genPVC("pvc-2", "3", map[string]string{"app": "db"},
		corev1.ClaimPending, "20Gi")

	cs := fake.NewSimpleClientset(pvcPending, pvcLost)
	fakeWatch := watch.NewRaceFreeFake()
	cs.PrependWatchReactor("persistentvolumeclaims", testcore.DefaultWatchReactor(fakeWatch, nil))

	var events []Event[*corev1.PersistentVolumeClaim]
	listed := make(chan struct{})
	var modWG sync.WaitGroup
	modWG.Add(1)
	var allWG sync.WaitGroup
	allWG.Add(1)
	var listedOnce, modOnce, allOnce sync.Once

	opts := WatcherOptions[*corev1.PersistentVolumeClaim]{
		ListOptions: metav1.ListOptions{LabelSelector: "app=db"},
		Logger:      log.New(t.Output(), "", 0),
	}
	w := NewPVCWatcher(cs, defaultNamespace, opts,
		func(_ context.Context, ev Event[*corev1.PersistentVolumeClaim]) {
			events = append(events, ev)
			if _, ok := ev.(*InitialListComplete); ok {
				listedOnce.Do(func() { close(listed) })
			}
			if _, ok := ev.(*ModEvent[*corev1.PersistentVolumeClaim]); ok {
				modOnce.Do(modWG.Done)
			}
			if len(events) >= 6 {
				allOnce.Do(allWG.Done)
			}
		},
	)

	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Run(ctx)
	}()

	<-listed
	fakeWatch.Modify(pvcBound)
	modWG.Wait()

	// Stop and reset the fake watch to exercise watch reconnect.
	fakeWatch.Stop()
	fakeWatch.Reset()
	fakeWatch.Add(pvcAdded)
	fakeWatch.Delete(pvcLost)

	allWG.Wait()
	cancel()
	if runErr := <-errCh; runErr != nil {
		t.Fatalf("failed PVCWatcher.Run: %v", runErr)
	}

	expected := []Event[*corev1.PersistentVolumeClaim]{
		&CreateEvent[*corev1.PersistentVolumeClaim]{
			name: "pvc-1", rv: "3", Def: pvcPending, continues: true,
		},
		&CreateEvent[*corev1.PersistentVolumeClaim]{
			name: "pvc-lost", rv: "3", Def: pvcLost, continues: true,
		},
		&InitialListComplete{rv: "3"},
		&ModEvent[*corev1.PersistentVolumeClaim]{
			name: "pvc-1", rv: "2", Def: pvcBound, PrevDef: pvcPending, continues: false,
		},
		&CreateEvent[*corev1.PersistentVolumeClaim]{
			name: "pvc-2", rv: "3", Def: pvcAdded, continues: false,
		},
		&DeleteEvent[*corev1.PersistentVolumeClaim]{
			name: "pvc-lost", rv: "1", PrevDef: pvcLost, continues: false,
		},
	}

	cmpOpts := cmp.AllowUnexported(
		CreateEvent[*corev1.PersistentVolumeClaim]{},
		ModEvent[*corev1.PersistentVolumeClaim]{},
		DeleteEvent[*corev1.PersistentVolumeClaim]{},
		InitialListComplete{},
	)
	if diff := cmp.Diff(expected, events, cmpOpts); diff != "" {
		t.Errorf("mismatched PVC events (-want +got):\n%s", diff)
	}
}

type dummyPVCs struct {
	corev1client.PersistentVolumeClaimInterface
	l         sync.Mutex
	listRets  []*corev1.PersistentVolumeClaimList
	watchRets []struct {
		w   watch.Interface
		err error
	}
}

func (d *dummyPVCs) List(
	ctx context.Context, opts metav1.ListOptions,
) (*corev1.PersistentVolumeClaimList, error) {
	d.l.Lock()
	defer d.l.Unlock()
	if len(d.listRets) == 0 {
		return d.PersistentVolumeClaimInterface.List(ctx, opts)
	}
	front := d.listRets[0]
	d.listRets = d.listRets[1:]
	return front, nil
}

func (d *dummyPVCs) Watch(
	ctx context.Context, opts metav1.ListOptions,
) (watch.Interface, error) {
	d.l.Lock()
	defer d.l.Unlock()
	if len(d.watchRets) == 0 {
		return d.PersistentVolumeClaimInterface.Watch(ctx, opts)
	}
	front := d.watchRets[0]
	d.watchRets = d.watchRets[1:]
	return front.w, front.err
}

type fakePVCGetterCore struct {
	corev1client.CoreV1Interface
	pvcImpl corev1client.PersistentVolumeClaimInterface
}

func (f *fakePVCGetterCore) PersistentVolumeClaims(
	_ string,
) corev1client.PersistentVolumeClaimInterface {
	return f.pvcImpl
}

func TestPVCWatcherResyncAndSemanticEquality(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	pvcKeep := genPVC("pvc-keep", "1", map[string]string{"app": "db"},
		corev1.ClaimBound, "10Gi")
	// Semantically identical quantity ("10737418240" == "10Gi") and bumped RV only.
	pvcKeepSame := genPVC("pvc-keep", "5", map[string]string{"app": "db"},
		corev1.ClaimBound, "10737418240")
	pvcChange := genPVC("pvc-change", "1", map[string]string{"app": "db"},
		corev1.ClaimPending, "5Gi")
	pvcChanged := genPVC("pvc-change", "5", map[string]string{"app": "db"},
		corev1.ClaimBound, "5Gi")
	pvcGone := genPVC("pvc-gone", "1", map[string]string{"app": "db"},
		corev1.ClaimBound, "1Gi")

	cs := fake.NewSimpleClientset()
	cv1 := cs.CoreV1()
	dp := dummyPVCs{
		PersistentVolumeClaimInterface: cv1.PersistentVolumeClaims(defaultNamespace),
		listRets: []*corev1.PersistentVolumeClaimList{
			{
				ListMeta: metav1.ListMeta{ResourceVersion: "1"},
				Items:    []corev1.PersistentVolumeClaim{*pvcKeep, *pvcChange, *pvcGone},
			},
			{
				ListMeta: metav1.ListMeta{ResourceVersion: "5"},
				Items:    []corev1.PersistentVolumeClaim{*pvcKeepSame, *pvcChanged},
			},
		},
		watchRets: []struct {
			w   watch.Interface
			err error
		}{
			{err: goneErr{}},
		},
	}
	fakeCS := fakeCoreK8sClient{
		Clientset: cs,
		core:      &fakePVCGetterCore{CoreV1Interface: cv1, pvcImpl: &dp},
	}

	var events []Event[*corev1.PersistentVolumeClaim]
	opts := WatcherOptions[*corev1.PersistentVolumeClaim]{
		ListOptions: metav1.ListOptions{LabelSelector: "app=db"},
		Logger:      log.New(t.Output(), "", 0),
	}
	w := NewPVCWatcher(&fakeCS, defaultNamespace, opts,
		func(_ context.Context, ev Event[*corev1.PersistentVolumeClaim]) {
			events = append(events, ev)
			if len(events) >= 6 {
				cancel()
			}
		},
	)

	if runErr := w.Run(ctx); runErr != nil {
		t.Fatalf("failed PVCWatcher.Run: %v", runErr)
	}

	expected := []Event[*corev1.PersistentVolumeClaim]{
		&CreateEvent[*corev1.PersistentVolumeClaim]{
			name: "pvc-keep", rv: "1", Def: pvcKeep, continues: true,
		},
		&CreateEvent[*corev1.PersistentVolumeClaim]{
			name: "pvc-change", rv: "1", Def: pvcChange, continues: true,
		},
		&CreateEvent[*corev1.PersistentVolumeClaim]{
			name: "pvc-gone", rv: "1", Def: pvcGone, continues: true,
		},
		&InitialListComplete{rv: "1"},
		&ModEvent[*corev1.PersistentVolumeClaim]{
			name: "pvc-change", rv: "5", Def: pvcChanged, PrevDef: pvcChange, continues: true,
		},
		&DeleteEvent[*corev1.PersistentVolumeClaim]{
			name: "pvc-gone", rv: "5", PrevDef: pvcGone, continues: false,
		},
	}

	cmpOpts := cmp.AllowUnexported(
		CreateEvent[*corev1.PersistentVolumeClaim]{},
		ModEvent[*corev1.PersistentVolumeClaim]{},
		DeleteEvent[*corev1.PersistentVolumeClaim]{},
		InitialListComplete{},
	)
	if diff := cmp.Diff(expected, events, cmpOpts); diff != "" {
		t.Errorf("mismatched PVC resync events (-want +got):\n%s", diff)
	}
}
