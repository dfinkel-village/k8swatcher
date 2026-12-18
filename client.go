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
	"fmt"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// InitKubernetesInClusterClient initializes a [kubernetes.Interface] clientset
// using the in-cluster service account configuration.
// It returns an error when the process is not running inside a Kubernetes cluster.
func InitKubernetesInClusterClient() (kubernetes.Interface, error) {
	config, cfgErr := rest.InClusterConfig()
	if cfgErr != nil {
		return nil, fmt.Errorf("failed to load in-cluster k8s config: %w", cfgErr)
	}

	clientset, clientErr := kubernetes.NewForConfig(config)
	if clientErr != nil {
		return clientset, fmt.Errorf("failed to initialize kubernetes client: %w", clientErr)
	}
	return clientset, nil
}

// InitKubernetesExtraClusterClient initializes a [kubernetes.Interface] clientset
// from a kubeconfig file path and optional context override for out-of-cluster use.
func InitKubernetesExtraClusterClient(configPath, context string) (kubernetes.Interface, error) {
	loadingRules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: configPath}
	overrides := &clientcmd.ConfigOverrides{CurrentContext: context}
	clientCfg, cfgErr := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		loadingRules, overrides,
	).ClientConfig()
	if cfgErr != nil {
		return nil, fmt.Errorf("failed to configure k8s client: %w", cfgErr)
	}
	return kubernetes.NewForConfig(clientCfg)
}
