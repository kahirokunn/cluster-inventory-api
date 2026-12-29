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

package addonmanager

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
	inventory "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
)

var _ = Describe("AddOnClass controller", func() {
	It("accepts a class of this manager and leaves the classes of other managers alone", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "class-accept-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "served"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: managerName}},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "foreign"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: "other.example.io"}},
		})).To(Succeed())

		served := &api.AddOnClass{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace.Name, Name: "served"}, served)).To(Succeed())
			g.Expect(served.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnAccepted),
				HaveField("Status", metav1.ConditionTrue),
				HaveField("Reason", "Accepted"),
				HaveField("ObservedGeneration", served.Generation),
			)))
		}).Should(Succeed())

		foreign := &api.AddOnClass{}
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace.Name, Name: "foreign"}, foreign)).To(Succeed())
			g.Expect(foreign.Finalizers).To(BeEmpty())
			g.Expect(foreign.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnAccepted),
				HaveField("Status", metav1.ConditionUnknown),
				HaveField("Reason", "Pending"),
			)))
		}).Should(Succeed())
	})

	It("follows the shared parameters of a class as they appear and change", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "class-params-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "collector"},
			Spec: api.AddOnClassSpec{
				Manager:       api.AddOnManager{Name: managerName},
				ParametersRef: &api.AddOnParametersReference{Group: "example.io", Kind: "Settings", Name: "shared"},
			},
		})).To(Succeed())

		class := &api.AddOnClass{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace.Name, Name: "collector"}, class)).To(Succeed())
			g.Expect(class.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnAccepted),
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", "InvalidParameters"),
			)))
		}).Should(Succeed())

		settings := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "example.io/v1",
			"kind":       "Settings",
			"metadata":   map[string]any{"namespace": namespace.Name, "name": "shared"},
			"spec":       map[string]any{"value": "initial"},
		}}
		Expect(k8sClient.Create(ctx, settings)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace.Name, Name: "collector"}, class)).To(Succeed())
			g.Expect(class.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnAccepted),
				HaveField("Status", metav1.ConditionTrue),
			)))
		}).Should(Succeed())

		Expect(unstructured.SetNestedField(settings.Object, true, "spec", "invalid")).To(Succeed())
		Expect(k8sClient.Update(ctx, settings)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace.Name, Name: "collector"}, class)).To(Succeed())
			g.Expect(class.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnAccepted),
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", "InvalidParameters"),
			)))
		}).Should(Succeed())
	})

	It("keeps a class from being deleted while an AddOn selects it", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "class-protect-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		classKey := client.ObjectKey{Namespace: namespace.Name, Name: "collector"}
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: classKey.Namespace, Name: classKey.Name},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: managerName}},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "prod"},
			Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		})).To(Succeed())
		addonKey := client.ObjectKey{Namespace: namespace.Name, Name: "metrics"}
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: addonKey.Namespace, Name: addonKey.Name},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
				DeletionPolicy:    api.AddOnDeletionPolicyOrphan,
			},
		})).To(Succeed())

		class := &api.AddOnClass{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, classKey, class)).To(Succeed())
			g.Expect(class.Finalizers).To(ContainElement(managerName + "/class-protection"))
		}).Should(Succeed())

		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
		addon := &api.AddOn{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, classKey, class)).To(Succeed())
			g.Expect(class.DeletionTimestamp.IsZero()).To(BeFalse())
			g.Expect(class.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnAccepted),
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", "Deleting"),
			)))
			g.Expect(k8sClient.Get(ctx, addonKey, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnAccepted),
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", "Deleting"),
			)))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, classKey, class)).To(Succeed())
		}).Should(Succeed())

		Expect(k8sClient.Delete(ctx, addon)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, addonKey, addon))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, classKey, class))).To(BeTrue())
		}).Should(Succeed())
	})
})
