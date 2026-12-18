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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
)

// ConfigMapListerWatcher returns a [ListerWatcher] for [corev1.ConfigMap]
// resources in the given namespace.
func ConfigMapListerWatcher(
	cs kubernetes.Interface, namespace string,
) ListerWatcher[*corev1.ConfigMap] {
	return ListerWatcherFuncs[*corev1.ConfigMap]{
		ListFunc: func(
			ctx context.Context, opts metav1.ListOptions,
		) ([]*corev1.ConfigMap, ResourceVersion, error) {
			list, err := cs.CoreV1().ConfigMaps(namespace).List(ctx, opts)
			if err != nil {
				return nil, "", err
			}
			return itemsToPtrs(list.Items), ResourceVersion(list.ResourceVersion), nil
		},
		WatchFunc: func(
			ctx context.Context, opts metav1.ListOptions,
		) (watch.Interface, error) {
			return cs.CoreV1().ConfigMaps(namespace).Watch(ctx, opts)
		},
	}
}

// NewConfigMapWatcher constructs a [Watcher] for [corev1.ConfigMap] resources
// in k8sNamespace.
// Each callback in cbs executes in its own goroutine with sequential delivery
// guarantees after the synchronous initial list completes.
func NewConfigMapWatcher(
	cs kubernetes.Interface,
	k8sNamespace string,
	opts WatcherOptions[*corev1.ConfigMap],
	cbs ...ResourceEventCallback[*corev1.ConfigMap],
) *Watcher[*corev1.ConfigMap] {
	return NewWatcher(ConfigMapListerWatcher(cs, k8sNamespace), opts, cbs...)
}
