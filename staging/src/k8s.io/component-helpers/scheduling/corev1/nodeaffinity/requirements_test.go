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
	"testing"

	"github.com/google/go-cmp/cmp"
	v1 "k8s.io/api/core/v1"
)

func TestRequirementsCompleteAndOpen(t *testing.T) {
	node := FromLabels(map[string]string{"arch": "amd64", "size": "8"})
	compatible := FromNodeSelectorRequirements(
		v1.NodeSelectorRequirement{Key: "arch", Operator: v1.NodeSelectorOpNotIn, Values: []string{"arm64"}},
		v1.NodeSelectorRequirement{Key: "size", Operator: v1.NodeSelectorOpGt, Values: []string{"4"}},
	)
	if !node.Intersects(compatible) {
		t.Fatal("fixed labels should intersect compatible open requirements")
	}
	incompatible := FromNodeSelectorRequirements(v1.NodeSelectorRequirement{Key: "arch", Operator: v1.NodeSelectorOpIn, Values: []string{"arm64"}})
	if node.Intersects(incompatible) {
		t.Fatal("fixed amd64 labels must not intersect arm64")
	}
	requiresMissing := FromNodeSelectorRequirements(v1.NodeSelectorRequirement{Key: "gpu", Operator: v1.NodeSelectorOpExists})
	if node.Intersects(requiresMissing) {
		t.Fatal("complete labels must treat an omitted key as absent")
	}
}

func TestRequirementsIntersection(t *testing.T) {
	left := FromNodeSelectorRequirements(v1.NodeSelectorRequirement{Key: "zone", Operator: v1.NodeSelectorOpIn, Values: []string{"a", "b"}})
	right := FromNodeSelectorRequirements(v1.NodeSelectorRequirement{Key: "zone", Operator: v1.NodeSelectorOpNotIn, Values: []string{"b"}})
	got := left.Intersection(right).NodeSelectorRequirements()
	if len(got) != 1 || got[0].Operator != v1.NodeSelectorOpIn || len(got[0].Values) != 1 || got[0].Values[0] != "a" {
		t.Fatalf("unexpected intersection: %#v", got)
	}
}

func TestRequirementsAbsence(t *testing.T) {
	notIn := FromNodeSelectorRequirements(v1.NodeSelectorRequirement{Key: "capacity", Operator: v1.NodeSelectorOpNotIn, Values: []string{"spot"}})
	missing := FromLabels(map[string]string{})
	if !notIn.Intersects(missing) {
		t.Fatal("NotIn must match a missing label, matching Kubernetes selector semantics")
	}
	exists := FromNodeSelectorRequirements(v1.NodeSelectorRequirement{Key: "capacity", Operator: v1.NodeSelectorOpExists})
	if exists.Intersects(missing) {
		t.Fatal("Exists must not match a missing label")
	}
}

func TestIntersectionSerializationPreservesAllConstraints(t *testing.T) {
	tests := []struct {
		name  string
		left  v1.NodeSelectorRequirement
		right v1.NodeSelectorRequirement
		want  []v1.NodeSelectorRequirement
	}{
		{
			name:  "numeric bound and excluded value",
			left:  v1.NodeSelectorRequirement{Key: "generation", Operator: v1.NodeSelectorOpGt, Values: []string{"5"}},
			right: v1.NodeSelectorRequirement{Key: "generation", Operator: v1.NodeSelectorOpNotIn, Values: []string{"7"}},
			want: []v1.NodeSelectorRequirement{
				{Key: "generation", Operator: v1.NodeSelectorOpGt, Values: []string{"5"}},
				{Key: "generation", Operator: v1.NodeSelectorOpNotIn, Values: []string{"7"}},
			},
		},
		{
			name:  "exists and excluded value",
			left:  v1.NodeSelectorRequirement{Key: "capacity", Operator: v1.NodeSelectorOpExists},
			right: v1.NodeSelectorRequirement{Key: "capacity", Operator: v1.NodeSelectorOpNotIn, Values: []string{"spot"}},
			want: []v1.NodeSelectorRequirement{
				{Key: "capacity", Operator: v1.NodeSelectorOpExists},
				{Key: "capacity", Operator: v1.NodeSelectorOpNotIn, Values: []string{"spot"}},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := FromNodeSelectorRequirements(test.left).Intersection(FromNodeSelectorRequirements(test.right)).NodeSelectorRequirements()
			if diff := cmp.Diff(test.want, got); diff != "" {
				t.Fatalf("unexpected serialized intersection (-want +got):\n%s", diff)
			}
		})
	}
}
