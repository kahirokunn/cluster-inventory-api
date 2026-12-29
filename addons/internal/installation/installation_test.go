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

package installation_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	install "sigs.k8s.io/cluster-inventory-api/addons/internal/installation"
	manager "sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

var _ = Describe("AddOn installation ownership", func() {
	It("prunes obsolete fields but preserves external fields and replacement objects", func(ctx context.Context) {
		target, err := client.New(cfg, client.Options{})
		Expect(err).NotTo(HaveOccurred())
		scope := manager.Scope{ManagerName: "test.example.io", Target: target,
			AddOn: &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "test-addon"}}}
		name := "config-" + rand.String(6)
		desired := func(data map[string]any) *install.Resource {
			cm := &install.Resource{}
			cm.SetAPIVersion("v1")
			cm.SetKind("ConfigMap")
			cm.SetNamespace(testNamespace)
			cm.SetName(name)
			cm.Object["data"] = data
			install.Bundle{cm}.Mark(scope)
			return cm
		}
		initial := desired(map[string]any{"update": "old", "remove": "old"})
		Expect(install.Ensure(ctx, scope, initial)).To(Succeed())
		configs := kubernetesClient.CoreV1().ConfigMaps(testNamespace)
		_, err = configs.Patch(ctx, name, types.MergePatchType, []byte(`{"data":{"external":"preserve"}}`),
			metav1.PatchOptions{FieldManager: "another-controller"})
		Expect(err).NotTo(HaveOccurred())
		next := desired(map[string]any{"update": "new"})
		Expect(install.Ensure(ctx, scope, next)).To(Succeed())
		current, err := configs.Get(ctx, name, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(current.Data).To(Equal(map[string]string{"update": "new", "external": "preserve"}))
		Expect(install.Ensure(ctx, scope, next)).To(Succeed())
		unchanged, err := configs.Get(ctx, name, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(unchanged.ResourceVersion).To(Equal(current.ResourceVersion))
		Expect(configs.Delete(ctx, name, metav1.DeleteOptions{})).To(Succeed())
		current.ObjectMeta = metav1.ObjectMeta{Name: name}
		_, err = configs.Create(ctx, current, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(install.Ensure(ctx, scope, next)).To(MatchError(manager.ErrOwnershipConflict))
		state, err := install.Bundle{next}.Delete(ctx, scope)
		Expect(err).NotTo(HaveOccurred())
		Expect(state).To(Equal(manager.CleanupRemoved))
		_, err = configs.Get(ctx, name, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
	})

	It("repairs service selector and port drift while preserving additional ports", func(ctx context.Context) {
		target, err := client.New(cfg, client.Options{})
		Expect(err).NotTo(HaveOccurred())
		scope := manager.Scope{ManagerName: "test.example.io", Target: target,
			AddOn: &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "service-owner"}}}
		svc := &unstructured.Unstructured{}
		svc.SetAPIVersion("v1")
		svc.SetKind("Service")
		svc.SetName("http-" + rand.String(6))
		svc.SetNamespace(testNamespace)
		svc.Object["spec"] = map[string]any{
			"selector": map[string]any{"app": "web"},
			"ports": []any{map[string]any{
				"name": "web", "protocol": "TCP", "port": int64(80), "targetPort": int64(8080),
			}},
		}
		b := install.Bundle{svc}
		b.Mark(scope)
		Expect(b.Ensure(ctx, scope)).To(Succeed())
		services := kubernetesClient.CoreV1().Services(testNamespace)
		change := func(patch string) metav1.ConditionStatus {
			_, err := services.Patch(ctx, svc.GetName(), types.StrategicMergePatchType, []byte(patch),
				metav1.PatchOptions{FieldManager: "other"})
			Expect(err).NotTo(HaveOccurred())
			obs, err := b.Check(ctx, scope)
			Expect(err).NotTo(HaveOccurred())
			return obs.Applied
		}
		Expect(change(`{"spec":{"selector":{"extra":"label"}}}`)).To(Equal(metav1.ConditionFalse))
		Expect(b.Ensure(ctx, scope)).To(Succeed())
		repaired, err := services.Get(ctx, svc.GetName(), metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(repaired.Spec.Selector).To(Equal(map[string]string{"app": "web"}))
		Expect(change(`{"spec":{"ports":[{"name":"metrics","port":9090,"protocol":"TCP"}]}}`)).To(Equal(metav1.ConditionTrue))
		Expect(change(`{"spec":{"ports":[{"port":80,"targetPort":8090}]}}`)).To(Equal(metav1.ConditionFalse))
		Expect(b.Ensure(ctx, scope)).To(Succeed())
		current, err := services.Get(ctx, svc.GetName(), metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(current.Spec.Ports).To(HaveLen(2))
		obs, err := b.Check(ctx, scope)
		Expect(err).NotTo(HaveOccurred())
		Expect(obs.Applied).To(Equal(metav1.ConditionTrue))
	})
})
