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
	"errors"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"

	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
	inventory "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
	"sigs.k8s.io/cluster-inventory-api/pkg/access"
)

var _ = Describe("AddOn controller", func() {
	It("protects the AddOn before applying and reports the observed installation", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-install-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "collector"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: managerName}},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "prod"},
			Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		})).To(Succeed())
		key := client.ObjectKey{Namespace: namespace.Name, Name: "metrics"}
		driver.setObservation(key, Observation{
			Applied: metav1.ConditionFalse, UpToDate: metav1.ConditionFalse, Available: metav1.ConditionTrue,
		})
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		})).To(Succeed())

		addon := &api.AddOn{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Finalizers).To(ContainElement(managerName + "/installation"))
			g.Expect(addon.Labels).To(HaveKeyWithValue(api.LabelAddOnManagerKey, managerName))
			g.Expect(driver.applyCount(key)).To(BeNumerically(">", 0))
			g.Expect(addon.Status.Conditions).To(ContainElements(
				SatisfyAll(HaveField("Type", api.AddOnAccepted), HaveField("Status", metav1.ConditionTrue)),
				SatisfyAll(HaveField("Type", api.AddOnClusterProfileResolved), HaveField("Status", metav1.ConditionTrue)),
				SatisfyAll(HaveField("Type", api.AddOnParametersResolved), HaveField("Status", metav1.ConditionTrue)),
				SatisfyAll(
					HaveField("Type", api.AddOnApplied),
					HaveField("Status", metav1.ConditionFalse),
					HaveField("Reason", "NotApplied"),
					HaveField("ObservedGeneration", addon.Generation),
				),
				SatisfyAll(HaveField("Type", api.AddOnAvailable), HaveField("Status", metav1.ConditionTrue)),
			))
		}).Should(Succeed())
		Expect(driver.lastScope(key).ManagerName).To(Equal(managerName))
		Expect(driver.lastScope(key).Target).NotTo(BeNil())

		driver.setObservation(key, Observation{
			Applied: metav1.ConditionTrue, UpToDate: metav1.ConditionTrue, Available: metav1.ConditionFalse,
		})
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElements(
				SatisfyAll(HaveField("Type", api.AddOnApplied), HaveField("Status", metav1.ConditionTrue)),
				SatisfyAll(HaveField("Type", api.AddOnUpToDate), HaveField("Status", metav1.ConditionTrue)),
				SatisfyAll(
					HaveField("Type", api.AddOnAvailable),
					HaveField("Status", metav1.ConditionFalse),
					HaveField("Reason", "Unavailable"),
				),
			))
		}).Should(Succeed())
	})

	It("leaves the installation untouched without a ClusterProfile and resumes cleanup later", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-access-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "collector"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: managerName}},
		})).To(Succeed())
		profileKey := client.ObjectKey{Namespace: namespace.Name, Name: "prod"}
		Expect(k8sClient.Create(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: profileKey.Namespace, Name: profileKey.Name},
			Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		})).To(Succeed())
		key := client.ObjectKey{Namespace: namespace.Name, Name: "metrics"}
		driver.setObservation(key, Observation{
			Applied: metav1.ConditionTrue, UpToDate: metav1.ConditionTrue, Available: metav1.ConditionTrue,
		})
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		})).To(Succeed())

		addon := &api.AddOn{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElement(
				SatisfyAll(HaveField("Type", api.AddOnAvailable), HaveField("Status", metav1.ConditionTrue)),
			))
		}).Should(Succeed())

		Expect(k8sClient.Delete(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: profileKey.Namespace, Name: profileKey.Name},
		})).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElements(
				SatisfyAll(
					HaveField("Type", api.AddOnClusterProfileResolved),
					HaveField("Status", metav1.ConditionFalse),
					HaveField("Reason", "ProfileUnavailable"),
				),
				SatisfyAll(HaveField("Type", api.AddOnAvailable), HaveField("Status", metav1.ConditionUnknown)),
			))
		}).Should(Succeed())

		driver.setObservation(key, Observation{Applied: metav1.ConditionFalse})
		Expect(k8sClient.Delete(ctx, addon)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnUpToDate),
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", "CleanupBlocked"),
			)))
		}).Should(Succeed())
		Expect(driver.applyCount(key)).To(BeZero())
		Expect(driver.deleteCount(key)).To(BeZero())

		driver.setCleanup(key, CleanupRemoving)
		Expect(k8sClient.Create(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:  profileKey.Namespace,
				Name:       profileKey.Name,
				Finalizers: []string{"inventory.example.io/access"},
			},
			Spec: inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		})).To(Succeed())
		Expect(k8sClient.Delete(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: profileKey.Namespace, Name: profileKey.Name},
		})).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(driver.deleteCount(key)).To(BeNumerically(">", 0))
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElements(
				SatisfyAll(
					HaveField("Type", api.AddOnClusterProfileResolved),
					HaveField("Status", metav1.ConditionFalse),
					HaveField("Message", "Using terminating ClusterProfile for cleanup only"),
				),
				SatisfyAll(
					HaveField("Type", api.AddOnUpToDate),
					HaveField("Status", metav1.ConditionFalse),
					HaveField("Reason", "Deleting"),
				),
			))
		}).Should(Succeed())

		driver.setCleanup(key, CleanupRemoved)
		Eventually(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key, addon))).To(BeTrue())
		}).Should(Succeed())

		profile := &inventory.ClusterProfile{}
		Expect(k8sClient.Get(ctx, profileKey, profile)).To(Succeed())
		profile.Finalizers = nil
		Expect(k8sClient.Update(ctx, profile)).To(Succeed())
	})

	It("releases an AddOn with the Orphan policy without removing the installation", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-orphan-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "collector"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: managerName}},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "prod"},
			Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		})).To(Succeed())
		key := client.ObjectKey{Namespace: namespace.Name, Name: "metrics"}
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:  key.Namespace,
				Name:       key.Name,
				Finalizers: []string{"another.example.io/protect"},
			},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
				DeletionPolicy:    api.AddOnDeletionPolicyOrphan,
			},
		})).To(Succeed())

		addon := &api.AddOn{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Finalizers).To(ConsistOf("another.example.io/protect", managerName+"/installation"))
		}).Should(Succeed())

		Expect(k8sClient.Delete(ctx, addon)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Finalizers).To(ConsistOf("another.example.io/protect"))
		}).Should(Succeed())
		Expect(driver.deleteCount(key)).To(BeZero())

		addon.Finalizers = nil
		Expect(k8sClient.Update(ctx, addon)).To(Succeed())
	})

	It("ignores an AddOn until its class selects this manager", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-select-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		platform := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-platform-"}}
		Expect(k8sClient.Create(ctx, platform)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "foreign"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: "other.example.io"}},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "example.io/v1",
			"kind":       "Settings",
			"metadata":   map[string]any{"namespace": platform.Name, "name": "shared"},
			"spec":       map[string]any{"value": "initial"},
		}})).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: platform.Name, Name: "served"},
			Spec: api.AddOnClassSpec{
				Manager:       api.AddOnManager{Name: managerName},
				ParametersRef: &api.AddOnParametersReference{Group: "example.io", Kind: "Settings", Name: "shared"},
			},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "prod"},
			Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		})).To(Succeed())
		key := client.ObjectKey{Namespace: namespace.Name, Name: "dns"}
		driver.setObservation(key, Observation{Applied: metav1.ConditionFalse})
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "foreign"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		})).To(Succeed())

		addon := &api.AddOn{}
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Finalizers).To(BeEmpty())
			g.Expect(addon.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnAccepted),
				HaveField("Status", metav1.ConditionUnknown),
				HaveField("Reason", "Pending"),
			)))
			g.Expect(driver.observeCount(key)).To(BeZero())
		}).Should(Succeed())

		addon.Spec.ClassRef = api.AddOnClassReference{Namespace: platform.Name, Name: "served"}
		Expect(k8sClient.Update(ctx, addon)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(driver.applyCount(key)).To(BeNumerically(">", 0))
			scope := driver.lastScope(key)
			g.Expect(scope.Class.Name).To(Equal("served"))
			g.Expect(scope.Class.Namespace).To(Equal(platform.Name))
			g.Expect(scope.Shared.Object).To(HaveKeyWithValue("spec", map[string]any{"value": "initial"}))
			g.Expect(scope.Profile.Name).To(Equal("prod"))
		}).Should(Succeed())
	})

	It("reconciles a steady AddOn again when the shared parameters of its class change", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-shared-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		settings := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "example.io/v1",
			"kind":       "Settings",
			"metadata":   map[string]any{"namespace": namespace.Name, "name": "shared"},
			"spec":       map[string]any{"value": "initial"},
		}}
		Expect(k8sClient.Create(ctx, settings)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "collector"},
			Spec: api.AddOnClassSpec{
				Manager:       api.AddOnManager{Name: managerName},
				ParametersRef: &api.AddOnParametersReference{Group: "example.io", Kind: "Settings", Name: "shared"},
			},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "prod"},
			Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		})).To(Succeed())
		key := client.ObjectKey{Namespace: namespace.Name, Name: "metrics"}
		driver.setObservation(key, Observation{
			Applied: metav1.ConditionTrue, UpToDate: metav1.ConditionTrue, Available: metav1.ConditionTrue,
		})
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		})).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(driver.lastScope(key).Shared).NotTo(BeNil())
			g.Expect(driver.lastScope(key).Shared.Object).To(HaveKeyWithValue("spec", map[string]any{"value": "initial"}))
		}).Should(Succeed())

		Expect(unstructured.SetNestedField(settings.Object, "changed", "spec", "value")).To(Succeed())
		Expect(k8sClient.Update(ctx, settings)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(driver.lastScope(key).Shared.Object).To(HaveKeyWithValue("spec", map[string]any{"value": "changed"}))
		}).Should(Succeed())
	})

	It("holds back an AddOn with invalid parameters until they are corrected", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-params-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		settings := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "example.io/v1",
			"kind":       "Settings",
			"metadata":   map[string]any{"namespace": namespace.Name, "name": "east"},
			"spec":       map[string]any{"invalid": true},
		}}
		Expect(k8sClient.Create(ctx, settings)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "collector"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: managerName}},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "prod"},
			Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		})).To(Succeed())
		key := client.ObjectKey{Namespace: namespace.Name, Name: "metrics"}
		driver.setObservation(key, Observation{Applied: metav1.ConditionFalse})
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
				ParametersRef:     &api.AddOnParametersReference{Group: "example.io", Kind: "Settings", Name: "east"},
			},
		})).To(Succeed())

		addon := &api.AddOn{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnParametersResolved),
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", "InvalidParameters"),
			)))
		}).Should(Succeed())
		Expect(addon.Finalizers).To(BeEmpty())
		Expect(driver.applyCount(key)).To(BeZero())

		Expect(unstructured.SetNestedField(settings.Object, false, "spec", "invalid")).To(Succeed())
		Expect(k8sClient.Update(ctx, settings)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnParametersResolved),
				HaveField("Status", metav1.ConditionTrue),
			)))
			g.Expect(driver.applyCount(key)).To(BeNumerically(">", 0))
			g.Expect(driver.lastScope(key).Individual).NotTo(BeNil())
		}).Should(Succeed())
	})

	It("ignores a ClusterProfile heartbeat but follows a change of its access settings", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-heartbeat-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "collector"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: managerName}},
		})).To(Succeed())
		profile := &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "prod"},
			Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		}
		Expect(k8sClient.Create(ctx, profile)).To(Succeed())
		key := client.ObjectKey{Namespace: namespace.Name, Name: "metrics"}
		driver.setObservation(key, Observation{
			Applied: metav1.ConditionTrue, UpToDate: metav1.ConditionTrue, Available: metav1.ConditionTrue,
		})
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		})).To(Succeed())
		addon := &api.AddOn{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElement(
				SatisfyAll(HaveField("Type", api.AddOnAvailable), HaveField("Status", metav1.ConditionTrue)),
			))
		}).Should(Succeed())
		Consistently(func() int { return driver.observeCount(key) }).Should(Equal(driver.observeCount(key)))
		observed := driver.observeCount(key)

		profile.Status.Conditions = []metav1.Condition{{
			Type:               inventory.ClusterConditionControlPlaneHealthy,
			Status:             metav1.ConditionTrue,
			Reason:             "Healthy",
			LastTransitionTime: metav1.Now(),
		}}
		Expect(k8sClient.Status().Update(ctx, profile)).To(Succeed())
		Consistently(func() int { return driver.observeCount(key) }).Should(Equal(observed))

		profile.Status.AccessProviders = []inventory.AccessProvider{{
			Name:    "reader",
			Cluster: inventory.Cluster{Server: "https://east.example.io"},
		}}
		Expect(k8sClient.Status().Update(ctx, profile)).To(Succeed())
		Eventually(func() int { return driver.observeCount(key) }).Should(BeNumerically(">", observed))
	})

	It("keeps the reported installation while its target connects, until the grace period ends", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-connect-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "collector"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: managerName}},
		})).To(Succeed())
		profile := &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "prod"},
			Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		}
		Expect(k8sClient.Create(ctx, profile)).To(Succeed())
		key := client.ObjectKey{Namespace: namespace.Name, Name: "metrics"}
		driver.setObservation(key, Observation{
			Applied: metav1.ConditionTrue, UpToDate: metav1.ConditionTrue, Available: metav1.ConditionTrue,
		})
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		})).To(Succeed())
		addon := &api.AddOn{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElement(
				SatisfyAll(HaveField("Type", api.AddOnAvailable), HaveField("Status", metav1.ConditionTrue)),
			))
		}).Should(Succeed())

		// The provider has no connection for the profile, as after a restart
		// of the manager. A changed access setting makes the controller look.
		target := multicluster.ClusterName(namespace.Name + "/prod")
		disengagedClusters.Store(target, true)
		DeferCleanup(func() { disengagedClusters.Delete(target) })
		profile.Status.AccessProviders = []inventory.AccessProvider{{
			Name:    "reader",
			Cluster: inventory.Cluster{Server: "https://east.example.io"},
		}}
		Expect(k8sClient.Status().Update(ctx, profile)).To(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnClusterProfileResolved),
				HaveField("Status", metav1.ConditionUnknown),
				HaveField("Reason", "Connecting"),
			)))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElements(
				SatisfyAll(HaveField("Type", api.AddOnApplied), HaveField("Status", metav1.ConditionTrue)),
				SatisfyAll(HaveField("Type", api.AddOnAvailable), HaveField("Status", metav1.ConditionTrue)),
			))
		}).Should(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElements(
				SatisfyAll(HaveField("Type", api.AddOnApplied), HaveField("Status", metav1.ConditionUnknown)),
				SatisfyAll(HaveField("Type", api.AddOnAvailable), HaveField("Status", metav1.ConditionUnknown)),
			))
		}).Should(Succeed())

		disengagedClusters.Delete(target)
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElements(
				SatisfyAll(HaveField("Type", api.AddOnClusterProfileResolved), HaveField("Status", metav1.ConditionTrue)),
				SatisfyAll(HaveField("Type", api.AddOnAvailable), HaveField("Status", metav1.ConditionTrue)),
			))
		}).Should(Succeed())
	})

	It("reports a failed apply, records an event and retries", func(ctx SpecContext) {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-apply-"}}
		Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "collector"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: managerName}},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "prod"},
			Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
		})).To(Succeed())
		key := client.ObjectKey{Namespace: namespace.Name, Name: "metrics"}
		driver.setObservation(key, Observation{Applied: metav1.ConditionFalse})
		driver.setApplyError(key, errors.New("target rejected the write"))
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		})).To(Succeed())

		addon := &api.AddOn{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElement(SatisfyAll(
				HaveField("Type", api.AddOnApplied),
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", "ApplyFailed"),
			)))
			var recorded eventsv1.EventList
			g.Expect(k8sClient.List(ctx, &recorded, client.InNamespace(namespace.Name))).To(Succeed())
			g.Expect(recorded.Items).To(ContainElement(SatisfyAll(
				HaveField("Reason", "ApplyFailed"),
				HaveField("Type", corev1.EventTypeWarning),
				HaveField("Regarding.Name", key.Name),
				HaveField("ReportingController", managerName),
			)))
		}).Should(Succeed())

		driver.setApplyError(key, nil)
		driver.setObservation(key, Observation{
			Applied: metav1.ConditionTrue, UpToDate: metav1.ConditionTrue, Available: metav1.ConditionTrue,
		})
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
			g.Expect(addon.Status.Conditions).To(ContainElement(
				SatisfyAll(HaveField("Type", api.AddOnApplied), HaveField("Status", metav1.ConditionTrue)),
			))
		}).Should(Succeed())
	})

	DescribeTable("reports a target that cannot be observed and recovers by polling",
		func(ctx SpecContext, observeErr error, status metav1.ConditionStatus, reason string) {
			namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "addon-observe-"}}
			Expect(k8sClient.Create(ctx, namespace)).To(Succeed())
			Expect(k8sClient.Create(ctx, &api.AddOnClass{
				ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "collector"},
				Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: managerName}},
			})).To(Succeed())
			Expect(k8sClient.Create(ctx, &inventory.ClusterProfile{
				ObjectMeta: metav1.ObjectMeta{Namespace: namespace.Name, Name: "prod"},
				Spec:       inventory.ClusterProfileSpec{ClusterManager: inventory.ClusterManager{Name: "test"}},
			})).To(Succeed())
			key := client.ObjectKey{Namespace: namespace.Name, Name: "metrics"}
			driver.setObserveError(key, observeErr)
			Expect(k8sClient.Create(ctx, &api.AddOn{
				ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
				Spec: api.AddOnSpec{
					ClassRef:          api.AddOnClassReference{Name: "collector"},
					ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
				},
			})).To(Succeed())

			addon := &api.AddOn{}
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
				g.Expect(addon.Status.Conditions).To(ContainElement(SatisfyAll(
					HaveField("Type", api.AddOnApplied),
					HaveField("Status", status),
					HaveField("Reason", reason),
				)))
			}).Should(Succeed())
			Expect(driver.applyCount(key)).To(BeZero())

			driver.setObserveError(key, nil)
			driver.setObservation(key, Observation{
				Applied: metav1.ConditionTrue, UpToDate: metav1.ConditionTrue, Available: metav1.ConditionTrue,
			})
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key, addon)).To(Succeed())
				g.Expect(addon.Status.Conditions).To(ContainElement(
					SatisfyAll(HaveField("Type", api.AddOnApplied), HaveField("Status", metav1.ConditionTrue)),
				))
			}).Should(Succeed())
		},
		Entry("an ownership conflict", fmt.Errorf("%w: name is occupied", ErrOwnershipConflict),
			metav1.ConditionFalse, "OwnershipConflict"),
		Entry("a failed read", errors.New("target is unreachable"), metav1.ConditionUnknown, "ReadFailed"),
	)
})

var _ = Describe("Target connection", func() {
	It("waits for the provider only while the access settings can produce a connection", func(ctx SpecContext) {
		providers := &access.Config{Providers: []access.Provider{{
			Name: "reader",
			ExecConfig: &clientcmdapi.ExecConfig{
				APIVersion: "client.authentication.k8s.io/v1",
				Command:    "reader",
			},
		}}}
		profile := &inventory.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Namespace: "fleet", Name: "prod"},
			Status: inventory.ClusterProfileStatus{AccessProviders: []inventory.AccessProvider{{
				Name:    "reader",
				Cluster: inventory.Cluster{Server: "https://east.example.io"},
			}}},
		}
		Expect(connect(ctx, unengaged{}, providers, &Scope{Profile: profile})).To(MatchError(errConnecting))

		profile.Status.AccessProviders[0].Cluster.CertificateAuthorityData = []byte("not a certificate")
		err := connect(ctx, unengaged{}, providers, &Scope{Profile: profile})
		Expect(err).To(HaveOccurred())
		Expect(err).NotTo(MatchError(errConnecting))
	})
})
