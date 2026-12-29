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

package integration

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/rand"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

var _ = Describe("AddOn API", func() {
	It("defaults pending conditions and allows status updates independent of the spec", func(ctx context.Context) {
		addons := clusterProfileClient.ApisV1alpha1().AddOns(testNamespace)
		a, err := addons.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Name: "collector-" + rand.String(5)},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector", Namespace: "platform-system"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "local"},
				ParametersRef: &api.AddOnParametersReference{Group: "", Kind: "ConfigMap", Name: "settings",
					Namespace: "shared"},
			},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		a, err = addons.Get(ctx, a.Name, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(a.Spec.DeletionPolicy).To(Equal(api.AddOnDeletionPolicyDelete))
		names := make([]string, 0, len(a.Status.Conditions))
		for _, c := range a.Status.Conditions {
			names = append(names, c.Type)
			Expect(c.Status).To(Equal(metav1.ConditionUnknown))
			Expect(c.Reason).To(Equal("Pending"))
			Expect(c.LastTransitionTime.Unix()).To(BeZero())
		}
		Expect(names).To(ConsistOf("Accepted", "ParametersResolved", "ClusterProfileResolved",
			"Applied", "UpToDate", "Available"))
		a.Status.Conditions[0].Status = metav1.ConditionTrue
		a.Status.Conditions[0].ObservedGeneration = a.Generation
		a, err = addons.UpdateStatus(ctx, a, metav1.UpdateOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(a.Status.Conditions[0].Status).To(Equal(metav1.ConditionTrue))
		a.Spec.ClassRef.Name = "other"
		a, err = addons.Update(ctx, a, metav1.UpdateOptions{})
		Expect(err).NotTo(HaveOccurred())
		a.Spec.ClusterProfileRef.Name = "another"
		_, err = addons.Update(ctx, a, metav1.UpdateOptions{})
		Expect(apierrors.IsInvalid(err)).To(BeTrue())
	})
	It("requires a domain name and keeps the selected manager immutable", func(ctx context.Context) {
		classes := clusterProfileClient.ApisV1alpha1().AddOnClasses(testNamespace)
		c := &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Name: "class-" + rand.String(5)},
			Spec: api.AddOnClassSpec{ParametersRef: &api.AddOnParametersReference{
				Group: "", Kind: "ConfigMap", Name: "settings",
				Namespace: "shared",
			}},
		}
		for _, name := range []string{"", "no-domain", "example.io/manager", "t..io"} {
			c.Spec.Manager.Name = name
			_, err := classes.Create(ctx, c, metav1.CreateOptions{})
			Expect(apierrors.IsInvalid(err)).To(BeTrue())
		}
		c.Spec.Manager.Name = "collector.example.io"
		_, err := classes.Create(ctx, c, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		c, err = classes.Get(ctx, c.Name, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(c.Status.Conditions).To(HaveLen(1))
		Expect(c.Status.Conditions[0].Type).To(Equal("Accepted"))
		Expect(c.Status.Conditions[0].Status).To(Equal(metav1.ConditionUnknown))
		c.Spec.Manager.Name = "other.example.io"
		_, err = classes.Update(ctx, c, metav1.UpdateOptions{})
		Expect(apierrors.IsInvalid(err)).To(BeTrue())
	})
})
