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

package certmanager

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	install "sigs.k8s.io/cluster-inventory-api/addons/internal/installation"
	manager "sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

func TestCleanupWaitsForUsersAndRetainsExistingCRDs(t *testing.T) {
	ctx := t.Context()
	scope := manager.Scope{ManagerName: "test.example.io",
		AddOn: &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "issuer"}}}
	for _, kind := range []string{"Issuer", "ClusterIssuer", "Certificate", "CertificateRequest", "Order", "Challenge"} {
		t.Run(kind, func(t *testing.T) {
			crd := &install.Resource{}
			crd.SetAPIVersion("apiextensions.k8s.io/v1")
			crd.SetKind(crdKind)
			crd.SetName("existing")
			group := "cert-manager.io"
			if kind == "Order" || kind == "Challenge" {
				group = "acme." + group
			}
			crd.Object["spec"] = map[string]any{"group": group, "names": map[string]any{"kind": kind}}
			user := &install.Resource{}
			user.SetAPIVersion(group + "/v1")
			user.SetKind(kind)
			user.SetName("client")
			if kind != "ClusterIssuer" {
				user.SetNamespace("client")
			}
			workload := &install.Resource{}
			workload.SetAPIVersion("apps/v1")
			workload.SetKind(deploymentKind)
			workload.SetName(namespace)
			workload.SetNamespace(namespace)
			install.Bundle{workload}.Mark(scope)
			d := &Driver{versions: map[string]install.Bundle{currentVersion: {crd, workload}}}
			deny := false
			scope.Target = fake.NewClientBuilder().WithObjects(crd, workload, user).WithInterceptorFuncs(interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if deny {
						return errors.New("access lost")
					}
					return c.List(ctx, list, opts...)
				},
			}).Build()
			duplicate := scope
			duplicate.AddOn = &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "duplicate"}}
			if state, err := d.Delete(ctx, duplicate); err != nil || state != manager.CleanupRemoved {
				t.Fatal("unrelated installation blocked deletion", err)
			}
			if state, err := d.Delete(ctx, scope); err != nil || state != manager.CleanupBlocked {
				t.Fatal("ignored a live resource", err)
			}
			if err := scope.Target.Delete(ctx, user); err != nil {
				t.Fatal(err)
			}
			deny = true
			if state, err := d.Delete(ctx, scope); err == nil || state != manager.CleanupBlocked {
				t.Fatal("ignored list failure")
			}
			if obj, err := install.Get(ctx, scope, workload); err != nil || obj == nil {
				t.Fatal("removed controller prematurely")
			}
			deny = false
			for _, want := range []manager.Cleanup{manager.CleanupRemoving, manager.CleanupRemoved} {
				if state, err := d.Delete(ctx, scope); err != nil || state != want {
					t.Fatalf("cleanup %v: %v", state, err)
				}
			}
			if obj, err := install.Get(ctx, scope, crd); err != nil || obj == nil {
				t.Fatal("removed existing CRD")
			}
		})
	}
}

func TestRegeneratedCAAfterWebhookDeploymentLoss(t *testing.T) {
	scope := manager.Scope{ManagerName: "test.example.io",
		AddOn: &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "issuer"}}}
	meta := metav1.ObjectMeta{Name: "cert-manager-webhook", Namespace: namespace,
		Annotations: map[string]string{install.Owner: "issuer"}, CreationTimestamp: metav1.NewTime(time.Unix(100, 0))}
	sa := &corev1.ServiceAccount{ObjectMeta: meta}
	svc := &corev1.Service{ObjectMeta: *meta.DeepCopy()}
	ca := &install.Resource{}
	ca.SetLabels(map[string]string{"app.kubernetes.io/managed-by": "cert-manager-webhook"})
	ca.SetAnnotations(map[string]string{"cert-manager.io/allow-direct-injection": "true"})
	check := func(want bool) {
		t.Helper()
		scope.Target = fake.NewClientBuilder().WithObjects(sa, svc).Build()
		if ok, err := webhookGenerated(t.Context(), scope, ca); err != nil || ok != want {
			t.Fatalf("generated=%v, want %v: %v", ok, want, err)
		}
	}
	ca.SetCreationTimestamp(metav1.NewTime(time.Unix(90, 0)))
	check(false)
	ca.SetCreationTimestamp(metav1.NewTime(time.Unix(110, 0)))
	check(true)
	svc.Annotations[install.Owner] = "unrelated"
	check(false)
}
