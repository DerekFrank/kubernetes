/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package nodeaffinity

import (
	"math"
	"strconv"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

// Requirements describes the label assignments allowed by a Node, a
// NodeOffering, or a NodeClaim term. A complete Requirements represents a fixed
// label map; an open Requirements represents constraints where omitted keys are
// unconstrained. Values are immutable: Intersection returns a new value.
type Requirements struct {
	labels   map[string]string
	reqs     map[string]Requirement
	complete bool
}

// Requirement is the allowed domain for one label key. Present label values are
// represented as either a finite set or its complement. Absence is tracked
// separately because NotIn and DoesNotExist both match a missing label while
// Exists, In, Gt, and Lt do not.
type Requirement struct {
	key         string
	values      sets.Set[string]
	complement  bool
	allowAbsent bool
	gte         *int
	lte         *int
}

// FromLabels returns complete Requirements backed by labels without copying.
// Every present key is its single value and every missing key does not exist.
func FromLabels(labels map[string]string) Requirements {
	return Requirements{labels: labels, complete: true}
}

// FromNodeSelectorRequirements returns open Requirements. Keys omitted from
// reqs may have any value or may be absent.
func FromNodeSelectorRequirements(reqs ...v1.NodeSelectorRequirement) Requirements {
	result := Requirements{reqs: map[string]Requirement{}}
	for _, req := range reqs {
		incoming := newRequirement(req)
		if current, ok := result.reqs[req.Key]; ok {
			incoming = current.intersection(incoming)
		}
		result.reqs[req.Key] = incoming
	}
	return result
}

// Get returns the domain for key. A missing key on complete Requirements must
// be absent; a missing key on open Requirements is unconstrained.
func (r Requirements) Get(key string) Requirement {
	if r.complete {
		if value, ok := r.labels[key]; ok {
			return Requirement{key: key, values: sets.New(value)}
		}
		return Requirement{key: key, values: sets.New[string](), allowAbsent: true}
	}
	if req, ok := r.reqs[key]; ok {
		return req
	}
	return Requirement{key: key, values: sets.New[string](), complement: true, allowAbsent: true}
}

// Intersects reports whether at least one label map satisfies both sets.
func (r Requirements) Intersects(other Requirements) bool {
	for key := range unionKeys(r, other) {
		if !r.Get(key).hasIntersection(other.Get(key)) {
			return false
		}
	}
	return true
}

// Intersection returns the label assignments that satisfy both sets.
func (r Requirements) Intersection(other Requirements) Requirements {
	result := Requirements{reqs: map[string]Requirement{}}
	for key := range unionKeys(r, other) {
		result.reqs[key] = r.Get(key).intersection(other.Get(key))
	}
	return result
}

// Empty reports whether no label map can satisfy these requirements.
func (r Requirements) Empty() bool {
	for key := range r.keys() {
		if r.Get(key).empty() {
			return true
		}
	}
	return false
}

// NodeSelectorRequirements serializes explicit constraints. Complete label maps
// serialize every present label and cannot serialize the implicit absence of all
// other keys.
func (r Requirements) NodeSelectorRequirements() []v1.NodeSelectorRequirement {
	result := make([]v1.NodeSelectorRequirement, 0, len(r.keys()))
	for key := range r.keys() {
		req := r.Get(key)
		result = append(result, req.nodeSelectorRequirements()...)
	}
	return result
}

func (r Requirements) keys() sets.Set[string] {
	result := sets.New[string]()
	if r.complete {
		for key := range r.labels {
			result.Insert(key)
		}
		return result
	}
	for key := range r.reqs {
		result.Insert(key)
	}
	return result
}

func unionKeys(left, right Requirements) sets.Set[string] {
	return left.keys().Union(right.keys())
}

func newRequirement(req v1.NodeSelectorRequirement) Requirement {
	r := Requirement{key: req.Key, values: sets.New[string]()}
	switch req.Operator {
	case v1.NodeSelectorOpIn:
		r.values.Insert(req.Values...)
	case v1.NodeSelectorOpNotIn:
		r.values.Insert(req.Values...)
		r.complement = true
		r.allowAbsent = true
	case v1.NodeSelectorOpExists:
		r.complement = true
	case v1.NodeSelectorOpDoesNotExist:
		r.allowAbsent = true
	case v1.NodeSelectorOpGt:
		r.complement = true
		if len(req.Values) == 1 {
			value, err := strconv.Atoi(req.Values[0])
			if err == nil && value != math.MaxInt {
				value++
				r.gte = &value
			} else {
				r.complement = false
			}
		}
	case v1.NodeSelectorOpLt:
		r.complement = true
		if len(req.Values) == 1 {
			value, err := strconv.Atoi(req.Values[0])
			if err == nil {
				value--
				r.lte = &value
			} else {
				r.complement = false
			}
		}
	default:
		// An invalid operator matches nothing. API validation reports the useful
		// error before this representation is constructed.
	}
	return r
}

func (r Requirement) intersection(other Requirement) Requirement {
	result := Requirement{
		key:         r.key,
		complement:  r.complement && other.complement,
		allowAbsent: r.allowAbsent && other.allowAbsent,
		gte:         maxIntPtr(r.gte, other.gte),
		lte:         minIntPtr(r.lte, other.lte),
	}
	if result.gte != nil && result.lte != nil && *result.gte > *result.lte {
		result.values = sets.New[string]()
		result.complement = false
		return result
	}
	switch {
	case r.complement && other.complement:
		result.values = r.values.Union(other.values)
	case r.complement:
		result.values = other.values.Difference(r.values)
	case other.complement:
		result.values = r.values.Difference(other.values)
	default:
		result.values = r.values.Intersection(other.values)
	}
	for value := range result.values {
		if !withinRequirementBounds(value, result.gte, result.lte) {
			result.values.Delete(value)
		}
	}
	if !result.complement {
		result.gte, result.lte = nil, nil
	}
	return result
}

func (r Requirement) hasIntersection(other Requirement) bool {
	if r.allowAbsent && other.allowAbsent {
		return true
	}
	gte := maxIntPtr(r.gte, other.gte)
	lte := minIntPtr(r.lte, other.lte)
	if gte != nil && lte != nil && *gte > *lte {
		return false
	}
	switch {
	case r.complement && other.complement:
		return true
	case r.complement:
		for value := range other.values {
			if !r.values.Has(value) && withinRequirementBounds(value, gte, lte) {
				return true
			}
		}
	case other.complement:
		for value := range r.values {
			if !other.values.Has(value) && withinRequirementBounds(value, gte, lte) {
				return true
			}
		}
	default:
		for value := range r.values {
			if other.values.Has(value) && withinRequirementBounds(value, gte, lte) {
				return true
			}
		}
	}
	return false
}

func (r Requirement) empty() bool {
	if r.allowAbsent {
		return false
	}
	if r.gte != nil && r.lte != nil && *r.gte > *r.lte {
		return true
	}
	return !r.complement && len(r.values) == 0
}

func (r Requirement) nodeSelectorRequirements() []v1.NodeSelectorRequirement {
	if r.gte != nil || r.lte != nil {
		result := make([]v1.NodeSelectorRequirement, 0, 3)
		if r.gte != nil {
			result = append(result, v1.NodeSelectorRequirement{Key: r.key, Operator: v1.NodeSelectorOpGt, Values: []string{strconv.Itoa(*r.gte - 1)}})
		}
		if r.lte != nil {
			result = append(result, v1.NodeSelectorRequirement{Key: r.key, Operator: v1.NodeSelectorOpLt, Values: []string{strconv.Itoa(*r.lte + 1)}})
		}
		if len(r.values) != 0 {
			result = append(result, v1.NodeSelectorRequirement{Key: r.key, Operator: v1.NodeSelectorOpNotIn, Values: sets.List(r.values)})
		}
		return result
	}
	switch {
	case r.complement && len(r.values) == 0:
		return []v1.NodeSelectorRequirement{{Key: r.key, Operator: v1.NodeSelectorOpExists}}
	case r.complement && r.allowAbsent:
		return []v1.NodeSelectorRequirement{{Key: r.key, Operator: v1.NodeSelectorOpNotIn, Values: sets.List(r.values)}}
	case r.complement:
		return []v1.NodeSelectorRequirement{
			{Key: r.key, Operator: v1.NodeSelectorOpExists},
			{Key: r.key, Operator: v1.NodeSelectorOpNotIn, Values: sets.List(r.values)},
		}
	case len(r.values) == 0:
		return []v1.NodeSelectorRequirement{{Key: r.key, Operator: v1.NodeSelectorOpDoesNotExist}}
	default:
		return []v1.NodeSelectorRequirement{{Key: r.key, Operator: v1.NodeSelectorOpIn, Values: sets.List(r.values)}}
	}
}

func withinRequirementBounds(value string, gte, lte *int) bool {
	if gte == nil && lte == nil {
		return true
	}
	numeric, err := strconv.Atoi(value)
	if err != nil {
		return false
	}
	return (gte == nil || numeric >= *gte) && (lte == nil || numeric <= *lte)
}

func maxIntPtr(left, right *int) *int {
	if left == nil {
		return right
	}
	if right == nil || *left >= *right {
		return left
	}
	return right
}

func minIntPtr(left, right *int) *int {
	if left == nil {
		return right
	}
	if right == nil || *left <= *right {
		return left
	}
	return right
}
