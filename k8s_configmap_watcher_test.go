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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	testcore "k8s.io/client-go/testing"
)

func genConfigMap(
	name string,
	rv string,
	labels map[string]string,
	data map[string]string,
	binaryData map[string][]byte,
) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{
			Kind:       "ConfigMap",
			APIVersion: "v1",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       defaultNamespace,
			Labels:          labels,
			ResourceVersion: rv,
		},
		Data:       data,
		BinaryData: binaryData,
	}
}

func TestConfigMapWatcherWatchAndReconnect(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cm1 := genConfigMap("cfg-1", "1", map[string]string{"app": "web"},
		map[string]string{"k": "v1"}, nil)
	cm2 := genConfigMap("cfg-2", "1", map[string]string{"app": "web"},
		map[string]string{"k": "v1"}, map[string][]byte{"bin": {1, 2}})
	cm1Mod := genConfigMap("cfg-1", "2", map[string]string{"app": "web"},
		map[string]string{"k": "v2"}, nil)
	cm3 := genConfigMap("cfg-3", "3", map[string]string{"app": "web"},
		map[string]string{"k": "v3"}, nil)

	cs := fake.NewSimpleClientset(cm1, cm2)
	fakeWatch := watch.NewRaceFreeFake()
	cs.PrependWatchReactor("configmaps", testcore.DefaultWatchReactor(fakeWatch, nil))

	var events []Event[*corev1.ConfigMap]
	listed := make(chan struct{})
	var modWG sync.WaitGroup
	modWG.Add(1)
	var allWG sync.WaitGroup
	allWG.Add(1)
	var listedOnce, modOnce, allOnce sync.Once

	opts := WatcherOptions[*corev1.ConfigMap]{
		ListOptions: metav1.ListOptions{LabelSelector: "app=web"},
		Logger:      log.New(t.Output(), "", 0),
	}
	w := NewConfigMapWatcher(cs, defaultNamespace, opts,
		func(_ context.Context, ev Event[*corev1.ConfigMap]) {
			events = append(events, ev)
			if _, ok := ev.(*InitialListComplete); ok {
				listedOnce.Do(func() { close(listed) })
			}
			if _, ok := ev.(*ModEvent[*corev1.ConfigMap]); ok {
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
	fakeWatch.Modify(cm1Mod)
	modWG.Wait()

	fakeWatch.Stop()
	fakeWatch.Reset()
	fakeWatch.Add(cm3)
	fakeWatch.Delete(cm2)

	allWG.Wait()
	cancel()
	if runErr := <-errCh; runErr != nil {
		t.Fatalf("failed ConfigMapWatcher.Run: %v", runErr)
	}

	expected := []Event[*corev1.ConfigMap]{
		&CreateEvent[*corev1.ConfigMap]{name: "cfg-1", rv: "3", Def: cm1, continues: true},
		&CreateEvent[*corev1.ConfigMap]{name: "cfg-2", rv: "3", Def: cm2, continues: true},
		&InitialListComplete{rv: "3"},
		&ModEvent[*corev1.ConfigMap]{
			name: "cfg-1", rv: "2", Def: cm1Mod, PrevDef: cm1, continues: false,
		},
		&CreateEvent[*corev1.ConfigMap]{name: "cfg-3", rv: "3", Def: cm3, continues: false},
		&DeleteEvent[*corev1.ConfigMap]{
			name: "cfg-2", rv: "1", PrevDef: cm2, continues: false,
		},
	}

	cmpOpts := cmp.AllowUnexported(
		CreateEvent[*corev1.ConfigMap]{},
		ModEvent[*corev1.ConfigMap]{},
		DeleteEvent[*corev1.ConfigMap]{},
		InitialListComplete{},
	)
	if diff := cmp.Diff(expected, events, cmpOpts); diff != "" {
		t.Errorf("mismatched ConfigMap events (-want +got):\n%s", diff)
	}
}

type dummyConfigMaps struct {
	corev1client.ConfigMapInterface
	l         sync.Mutex
	listRets  []*corev1.ConfigMapList
	watchRets []struct {
		w   watch.Interface
		err error
	}
}

func (d *dummyConfigMaps) List(
	ctx context.Context, opts metav1.ListOptions,
) (*corev1.ConfigMapList, error) {
	d.l.Lock()
	defer d.l.Unlock()
	if len(d.listRets) == 0 {
		return d.ConfigMapInterface.List(ctx, opts)
	}
	front := d.listRets[0]
	d.listRets = d.listRets[1:]
	return front, nil
}

func (d *dummyConfigMaps) Watch(
	ctx context.Context, opts metav1.ListOptions,
) (watch.Interface, error) {
	d.l.Lock()
	defer d.l.Unlock()
	if len(d.watchRets) == 0 {
		return d.ConfigMapInterface.Watch(ctx, opts)
	}
	front := d.watchRets[0]
	d.watchRets = d.watchRets[1:]
	return front.w, front.err
}

type fakeConfigMapGetterCore struct {
	corev1client.CoreV1Interface
	cmImpl corev1client.ConfigMapInterface
}

func (f *fakeConfigMapGetterCore) ConfigMaps(_ string) corev1client.ConfigMapInterface {
	return f.cmImpl
}

func TestConfigMapWatcherResync(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cmKeep := genConfigMap("cfg-keep", "1", map[string]string{"app": "web"},
		map[string]string{"k": "v1"}, nil)
	cmKeepRVBump := genConfigMap("cfg-keep", "5", map[string]string{"app": "web"},
		map[string]string{"k": "v1"}, nil)
	cmBin := genConfigMap("cfg-bin", "1", map[string]string{"app": "web"},
		nil, map[string][]byte{"b": {1, 2}})
	cmBinChanged := genConfigMap("cfg-bin", "5", map[string]string{"app": "web"},
		nil, map[string][]byte{"b": {1, 3}})
	cmGone := genConfigMap("cfg-gone", "1", map[string]string{"app": "web"},
		map[string]string{"k": "old"}, nil)

	cs := fake.NewSimpleClientset()
	cv1 := cs.CoreV1()
	dp := dummyConfigMaps{
		ConfigMapInterface: cv1.ConfigMaps(defaultNamespace),
		listRets: []*corev1.ConfigMapList{
			{
				ListMeta: metav1.ListMeta{ResourceVersion: "1"},
				Items:    []corev1.ConfigMap{*cmKeep, *cmBin, *cmGone},
			},
			{
				ListMeta: metav1.ListMeta{ResourceVersion: "5"},
				Items:    []corev1.ConfigMap{*cmKeepRVBump, *cmBinChanged},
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
		core:      &fakeConfigMapGetterCore{CoreV1Interface: cv1, cmImpl: &dp},
	}

	var events []Event[*corev1.ConfigMap]
	opts := WatcherOptions[*corev1.ConfigMap]{
		ListOptions: metav1.ListOptions{LabelSelector: "app=web"},
		Logger:      log.New(t.Output(), "", 0),
	}
	w := NewConfigMapWatcher(&fakeCS, defaultNamespace, opts,
		func(_ context.Context, ev Event[*corev1.ConfigMap]) {
			events = append(events, ev)
			if len(events) >= 6 {
				cancel()
			}
		},
	)

	if runErr := w.Run(ctx); runErr != nil {
		t.Fatalf("failed ConfigMapWatcher.Run: %v", runErr)
	}

	expected := []Event[*corev1.ConfigMap]{
		&CreateEvent[*corev1.ConfigMap]{name: "cfg-keep", rv: "1", Def: cmKeep, continues: true},
		&CreateEvent[*corev1.ConfigMap]{name: "cfg-bin", rv: "1", Def: cmBin, continues: true},
		&CreateEvent[*corev1.ConfigMap]{name: "cfg-gone", rv: "1", Def: cmGone, continues: true},
		&InitialListComplete{rv: "1"},
		&ModEvent[*corev1.ConfigMap]{
			name: "cfg-bin", rv: "5", Def: cmBinChanged, PrevDef: cmBin, continues: true,
		},
		&DeleteEvent[*corev1.ConfigMap]{
			name: "cfg-gone", rv: "5", PrevDef: cmGone, continues: false,
		},
	}

	cmpOpts := cmp.AllowUnexported(
		CreateEvent[*corev1.ConfigMap]{},
		ModEvent[*corev1.ConfigMap]{},
		DeleteEvent[*corev1.ConfigMap]{},
		InitialListComplete{},
	)
	if diff := cmp.Diff(expected, events, cmpOpts); diff != "" {
		t.Errorf("mismatched ConfigMap resync events (-want +got):\n%s", diff)
	}
}
