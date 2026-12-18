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
	"maps"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/conversion"
)

// semanticEqualIgnoreRV compares Kubernetes API objects semantically while
// ignoring ObjectMeta.ResourceVersion so resyncs do not emit spurious ModEvents
// when only the server's resource version changed.
var semanticEqualIgnoreRV = func() conversion.Equalities {
	eq := apiequality.Semantic.Copy()
	if err := eq.AddFuncs(func(a, b metav1.ObjectMeta) bool {
		a.ResourceVersion = ""
		b.ResourceVersion = ""
		return apiequality.Semantic.DeepEqual(a, b)
	}); err != nil {
		panic(fmt.Errorf("failed to register ObjectMeta semantic equality: %w", err))
	}
	return eq
}()

type resourceTracker[T metav1.Object] struct {
	lastStatus  map[string]T
	lastVersion ResourceVersion
	equalFn     func(oldObj, newObj T) bool
}

func (p *resourceTracker[T]) get(name string) (T, bool) {
	obj, ok := p.lastStatus[name]
	return obj, ok
}

func (p *resourceTracker[T]) equal(oldObj, newObj T) bool {
	if p.equalFn != nil {
		return p.equalFn(oldObj, newObj)
	}
	return semanticEqualIgnoreRV.DeepEqual(oldObj, newObj)
}

func (p *resourceTracker[T]) recordEvent(ev Event[T]) {
	p.lastVersion = ev.ResourceVersion()

	switch pe := ev.(type) {
	case *CreateEvent[T]:
		p.lastStatus[ev.Name()] = pe.Def
	case *ModEvent[T]:
		p.lastStatus[ev.Name()] = pe.Def
	case *DeleteEvent[T]:
		delete(p.lastStatus, ev.Name())
	}
}

// synthesizeEvent compares obj against the last-seen state and returns a
// CreateEvent, ModEvent, or nil if the object is unchanged.
func (p *resourceTracker[T]) synthesizeEvent(obj T, listRV ResourceVersion) Event[T] {
	name := obj.GetName()
	rv := ResourceVersion(obj.GetResourceVersion())
	if rv == "" {
		rv = listRV
	}

	oldObj, present := p.lastStatus[name]
	p.lastStatus[name] = obj
	if rv != "" {
		p.lastVersion = rv
	}

	if present {
		if p.equal(oldObj, obj) {
			return nil
		}
		return &ModEvent[T]{
			name:    name,
			rv:      rv,
			Def:     obj,
			PrevDef: oldObj,
		}
	}
	return &CreateEvent[T]{
		name: name,
		rv:   rv,
		Def:  obj,
	}
}

// findRemoveDead removes any tracked resources absent from existingNames and
// returns a map from each dead resource name to its last-seen definition.
func (p *resourceTracker[T]) findRemoveDead(existingNames []string) map[string]T {
	dead := maps.Clone(p.lastStatus)
	if dead == nil {
		return map[string]T{}
	}
	for _, name := range existingNames {
		delete(dead, name)
	}
	for name := range dead {
		delete(p.lastStatus, name)
	}
	return dead
}
