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

package webhook

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

var _ = Describe("AddOn update webhook", func() {
	DescribeTable("validates a change of spec.classRef",
		func(ctx SpecContext, className, classNamespace, wantErr string) {
			fleet := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "fleet-"}}
			Expect(k8sClient.Create(ctx, fleet)).To(Succeed())
			shared := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "shared-"}}
			Expect(k8sClient.Create(ctx, shared)).To(Succeed())
			Expect(k8sClient.Create(ctx, &api.AddOnClass{
				ObjectMeta: metav1.ObjectMeta{Namespace: fleet.Name, Name: "current"},
				Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: "one.example.io"}},
			})).To(Succeed())
			Expect(k8sClient.Create(ctx, &api.AddOnClass{
				ObjectMeta: metav1.ObjectMeta{Namespace: shared.Name, Name: "same-manager"},
				Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: "one.example.io"}},
			})).To(Succeed())
			Expect(k8sClient.Create(ctx, &api.AddOnClass{
				ObjectMeta: metav1.ObjectMeta{Namespace: shared.Name, Name: "other-manager"},
				Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: "two.example.io"}},
			})).To(Succeed())
			terminating := &api.AddOnClass{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:  shared.Name,
					Name:       "terminating",
					Finalizers: []string{"example.io/protect"},
				},
				Spec: api.AddOnClassSpec{Manager: api.AddOnManager{Name: "one.example.io"}},
			}
			Expect(k8sClient.Create(ctx, terminating)).To(Succeed())
			Expect(k8sClient.Delete(ctx, terminating)).To(Succeed())

			addon := &api.AddOn{
				ObjectMeta: metav1.ObjectMeta{Namespace: fleet.Name, Name: "metrics"},
				Spec: api.AddOnSpec{
					ClassRef:          api.AddOnClassReference{Name: "current"},
					ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
				},
			}
			Expect(k8sClient.Create(ctx, addon)).To(Succeed())

			namespaces := map[string]string{"": "", "fleet": fleet.Name, "shared": shared.Name}
			addon.Spec.ClassRef = api.AddOnClassReference{
				Namespace: namespaces[classNamespace],
				Name:      api.ObjectName(className),
			}
			err := k8sClient.Update(ctx, addon)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())
			} else {
				Expect(err).To(MatchError(ContainSubstring(wantErr)))
			}
		},
		Entry("allows a class of the same manager in another namespace", "same-manager", "shared", ""),
		Entry("allows naming the current class with its namespace", "current", "fleet", ""),
		Entry("rejects a class that another manager serves", "other-manager", "shared",
			"spec.classRef: Forbidden: cannot select an AddOnClass that is served by a different manager"),
		Entry("rejects a class that does not exist", "missing", "shared", "spec.classRef: Not found"),
		Entry("rejects a terminating class", "terminating", "shared",
			"spec.classRef: Forbidden: cannot select a terminating AddOnClass"),
	)

	It("allows other changes while the selected class does not exist", func(ctx SpecContext) {
		fleet := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "fleet-"}}
		Expect(k8sClient.Create(ctx, fleet)).To(Succeed())
		addon := &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: fleet.Name, Name: "metrics"},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "missing"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		}
		Expect(k8sClient.Create(ctx, addon)).To(Succeed())

		addon.Spec.DeletionPolicy = api.AddOnDeletionPolicyOrphan
		Expect(k8sClient.Update(ctx, addon)).To(Succeed())
	})
})
