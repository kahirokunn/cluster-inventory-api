/*
Copyright The Kubernetes Authors.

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

package coredns

import (
	"errors"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	install "sigs.k8s.io/cluster-inventory-api/addons/internal/installation"
	manager "sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

func TestTakeoverRequiresCompleteConsentAndPreservesServiceIP(t *testing.T) {
	ctx := t.Context()
	scope := manager.Scope{ManagerName: "test.example.io",
		AddOn: &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "dns"}}, Resolved: true}
	d := &Driver{ProbeImage: "probe:test"}
	scope.Target = fake.NewClientBuilder().Build()
	b, err := d.desired(ctx, scope)
	if err != nil {
		t.Fatal(err)
	}
	var svc *install.Resource
	for _, o := range b {
		if o.GetKind() == serviceKind {
			svc = o.DeepCopy()
		}
	}
	svc.SetAnnotations(map[string]string{adoption: "dns"})
	const ip = "10.96.0.10"
	if err := unstructured.SetNestedField(svc.Object, ip, "spec", "clusterIP"); err != nil {
		t.Fatal(err)
	}
	old := legacyConfig()
	const custom = "corp.example:53 { forward . 192.0.2.1 }"
	old.Object["data"] = map[string]any{"Corefile": custom}
	scope.Target = fake.NewClientBuilder().WithObjects(svc, old).Build()
	if !errors.Is(claim(ctx, scope, b), errConflict) {
		t.Fatal("took over without approval for existing Corefile")
	}
	if found, err := install.Get(ctx, scope, svc); err != nil || install.Owns(scope, found) {
		t.Fatal("partial takeover")
	}
	old.SetAnnotations(map[string]string{adoption: "dns"})
	if err := scope.Target.Update(ctx, old); err != nil {
		t.Fatal(err)
	}
	extra := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: deployment, Namespace: namespace,
			Annotations: map[string]string{adoption: "dns"}},
		Spec: appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{
			"k8s-app": service, "other": "selector",
		}}},
	}
	if err := scope.Target.Create(ctx, extra); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(claim(ctx, scope, b), errConflict) {
		t.Fatal("accepted incompatible immutable selector")
	}
	if found, err := install.Get(ctx, scope, svc); err != nil || install.Owns(scope, found) {
		t.Fatal("claimed Service before preflight")
	}
	if err := scope.Target.Delete(ctx, extra); err != nil {
		t.Fatal(err)
	}
	if err := claim(ctx, scope, b); err != nil {
		t.Fatal(err)
	}
	inherited, err := d.desired(ctx, scope)
	if err != nil || inherited.Find("ConfigMap").GetName() == b.Find("ConfigMap").GetName() {
		t.Fatal("lost existing Corefile", err)
	}
	if oldConfigs, err := d.oldConfigs(ctx, scope, inherited.Find("ConfigMap").GetName()); err != nil ||
		len(oldConfigs) != 0 {
		t.Fatal("original Corefile would be pruned on rollout")
	}
	svc, err = install.Get(ctx, scope, svc)
	if err != nil || !install.Owns(scope, svc) || svc.GetAnnotations()[adoption] != "" {
		t.Fatal("claim failed")
	}
	if value, _, _ := unstructured.NestedString(svc.Object, "spec", "clusterIP"); value != ip {
		t.Fatal("changed ClusterIP")
	}
	replacement := svc.DeepCopy()
	if err := unstructured.SetNestedField(replacement.Object, "10.96.0.20", "spec", "clusterIP"); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(checkServiceIP(svc, replacement), manager.ErrInvalidConfiguration) {
		t.Fatal("accepted a different ClusterIP")
	}
	scope.Resolved = false
	if _, err := d.Delete(ctx, scope); err != nil {
		t.Fatal(err)
	}
	if err := scope.Target.Get(ctx, client.ObjectKeyFromObject(svc), svc); err == nil || client.IgnoreNotFound(err) != nil {
		t.Fatalf("adopted Service not removed: %v", err)
	}
}

func TestServiceSelectorBlocksAdoptionButAllowsRepair(t *testing.T) {
	ctx := t.Context()
	scope := manager.Scope{ManagerName: "test.example.io",
		AddOn: &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "dns"}}}
	svc := &install.Resource{}
	svc.SetAPIVersion("v1")
	svc.SetKind(serviceKind)
	svc.SetName(service)
	svc.SetNamespace(namespace)
	svc.Object["spec"] = map[string]any{"selector": map[string]any{"k8s-app": service}}
	current := svc.DeepCopy()
	current.SetAnnotations(map[string]string{adoption: "dns"})
	if err := unstructured.SetNestedField(current.Object, "label", "spec", "selector", "extra"); err != nil {
		t.Fatal(err)
	}
	scope.Target = fake.NewClientBuilder().WithObjects(current).Build()
	if !errors.Is(claim(ctx, scope, install.Bundle{svc}), errConflict) {
		t.Fatal("accepted an incompatible Service selector")
	}
	current.SetAnnotations(map[string]string{install.Owner: "dns"})
	if err := scope.Target.Update(ctx, current); err != nil {
		t.Fatal(err)
	}
	if err := claim(ctx, scope, install.Bundle{svc}); err != nil {
		t.Fatal("blocked repair of the managed Service selector", err)
	}
}

func TestAdoptionAcceptsEquivalentIPv6ServiceIP(t *testing.T) {
	ctx := t.Context()
	scope := manager.Scope{ManagerName: "test.example.io",
		AddOn: &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "dns"}}, Resolved: true,
		Shared: &install.Resource{Object: map[string]any{"spec": map[string]any{"serviceIP": "fd00:10:96:0::a"}}},
		Target: fake.NewClientBuilder().Build()}
	d := &Driver{ProbeImage: "probe:test"}
	b, err := d.desired(ctx, scope)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range b {
		if o.GetKind() == serviceKind {
			current := o.DeepCopy()
			current.SetAnnotations(map[string]string{adoption: "dns"})
			if err := unstructured.SetNestedField(current.Object, "fd00:10:96::a", "spec", "clusterIP"); err != nil {
				t.Fatal(err)
			}
			if err := scope.Target.Create(ctx, current); err != nil {
				t.Fatal(err)
			}
			if err := claim(ctx, scope, b); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Fatal("missing Service")
}

func TestLostServiceRecoversOnlyFromOwnedDeployment(t *testing.T) {
	scope := manager.Scope{ManagerName: "test.example.io",
		AddOn:  &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "dns"}},
		Target: fake.NewClientBuilder().Build(), Resolved: true}
	d := &Driver{ProbeImage: "probe:test"}
	ctx := t.Context()
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: deployment,
		Annotations: map[string]string{install.Owner: "other", serviceAddress: "10.96.0.10"}}}
	if err := scope.Target.Create(ctx, dep); err != nil {
		t.Fatal(err)
	}
	if ip, err := serviceIP(ctx, scope); err != nil || ip != "" {
		t.Fatal("trusted a different installation", ip, err)
	}
	dep.Annotations[install.Owner] = "dns"
	if err := scope.Target.Update(ctx, dep); err != nil {
		t.Fatal(err)
	}
	b, err := d.desired(ctx, scope)
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range b {
		if obj.GetKind() == serviceKind {
			if ip, _, _ := unstructured.NestedString(obj.Object, "spec", "clusterIP"); ip != "10.96.0.10" {
				t.Fatal("lost DNS address", ip)
			}
			return
		}
	}
	t.Fatal("missing replacement Service")
}

func TestMissingDNSServiceDistinguishesOutageFromFirstInstall(t *testing.T) {
	scope := manager.Scope{ManagerName: "test.example.io",
		AddOn:  &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "dns"}},
		Target: fake.NewClientBuilder().Build()}
	if got, err := serving(t.Context(), scope); err != nil || got != metav1.ConditionUnknown {
		t.Fatalf("first install: %s, %v", got, err)
	}
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: deployment,
		Annotations: map[string]string{install.Owner: "dns"}}}
	if err := scope.Target.Create(t.Context(), dep); err != nil {
		t.Fatal(err)
	}
	if got, err := serving(t.Context(), scope); err != nil || got != metav1.ConditionFalse {
		t.Fatalf("missing Service on managed DNS: %s, %v", got, err)
	}
}
