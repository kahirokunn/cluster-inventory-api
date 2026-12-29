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
	"context"
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

// pagedReader serves a fixed sequence of AddOn list pages and records the
// continue tokens that it was asked for.
type pagedReader struct {
	client.Reader
	pages     []api.AddOnList
	continues []string
	err       error
}

func (r *pagedReader) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if r.err != nil {
		return r.err
	}
	options := &client.ListOptions{}
	options.ApplyOptions(opts)
	r.continues = append(r.continues, options.Continue)
	r.pages[len(r.continues)-1].DeepCopyInto(list.(*api.AddOnList))
	return nil
}

var _ = Describe("AddOnClass delete webhook", func() {
	It("rejects deleting a class until no AddOn selects it", func(ctx SpecContext) {
		fleet := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "fleet-"}}
		Expect(k8sClient.Create(ctx, fleet)).To(Succeed())
		shared := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "shared-"}}
		Expect(k8sClient.Create(ctx, shared)).To(Succeed())
		selected := &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: shared.Name, Name: "selected"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: "one.example.io"}},
		}
		Expect(k8sClient.Create(ctx, selected)).To(Succeed())
		addon := &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: fleet.Name, Name: "metrics"},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Namespace: shared.Name, Name: "selected"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		}
		Expect(k8sClient.Create(ctx, addon)).To(Succeed())

		Expect(k8sClient.Delete(ctx, selected)).To(MatchError(ContainSubstring(
			"AddOn " + fleet.Name + "/metrics still selects this class")))
		Expect(k8sClient.DeleteAllOf(ctx, &api.AddOnClass{}, client.InNamespace(shared.Name))).To(MatchError(
			ContainSubstring("still selects this class")))

		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: shared.Name, Name: "replacement"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: "one.example.io"}},
		})).To(Succeed())
		addon.Spec.ClassRef = api.AddOnClassReference{Namespace: shared.Name, Name: "replacement"}
		Expect(k8sClient.Update(ctx, addon)).To(Succeed())
		Expect(k8sClient.Delete(ctx, selected)).To(Succeed())
	})

	It("allows deleting an unselected class that shares its name with a selected one", func(ctx SpecContext) {
		fleet := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "fleet-"}}
		Expect(k8sClient.Create(ctx, fleet)).To(Succeed())
		shared := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "shared-"}}
		Expect(k8sClient.Create(ctx, shared)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: fleet.Name, Name: "collector"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: "one.example.io"}},
		})).To(Succeed())
		unselected := &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: shared.Name, Name: "collector"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: "one.example.io"}},
		}
		Expect(k8sClient.Create(ctx, unselected)).To(Succeed())
		Expect(k8sClient.Create(ctx, &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{Namespace: fleet.Name, Name: "metrics"},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		})).To(Succeed())

		Expect(k8sClient.Delete(ctx, unselected)).To(Succeed())
	})

	It("keeps rejecting the deletion while the selecting AddOn is terminating", func(ctx SpecContext) {
		fleet := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "fleet-"}}
		Expect(k8sClient.Create(ctx, fleet)).To(Succeed())
		class := &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: fleet.Name, Name: "collector"},
			Spec:       api.AddOnClassSpec{Manager: api.AddOnManager{Name: "one.example.io"}},
		}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		addon := &api.AddOn{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:  fleet.Name,
				Name:       "metrics",
				Finalizers: []string{"one.example.io/installation"},
			},
			Spec: api.AddOnSpec{
				ClassRef:          api.AddOnClassReference{Name: "collector"},
				ClusterProfileRef: api.AddOnClusterProfileReference{Name: "prod"},
			},
		}
		Expect(k8sClient.Create(ctx, addon)).To(Succeed())
		Expect(k8sClient.Delete(ctx, addon)).To(Succeed())

		Expect(k8sClient.Delete(ctx, class)).To(MatchError(ContainSubstring("still selects this class")))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(addon), addon)).To(Succeed())
		addon.Finalizers = nil
		Expect(k8sClient.Update(ctx, addon)).To(Succeed())
		Expect(k8sClient.Delete(ctx, class)).To(Succeed())
	})

	It("reads every page of AddOns before allowing the deletion", func(ctx SpecContext) {
		reader := &pagedReader{pages: []api.AddOnList{
			{
				ListMeta: metav1.ListMeta{Continue: "next"},
				Items: []api.AddOn{{
					ObjectMeta: metav1.ObjectMeta{Namespace: "fleet", Name: "other"},
					Spec:       api.AddOnSpec{ClassRef: api.AddOnClassReference{Name: "unrelated"}},
				}},
			},
			{
				Items: []api.AddOn{{
					ObjectMeta: metav1.ObjectMeta{Namespace: "fleet", Name: "metrics"},
					Spec:       api.AddOnSpec{ClassRef: api.AddOnClassReference{Name: "collector"}},
				}},
			},
		}}
		validator := &AddOnClassValidator{Reader: reader}

		_, err := validator.ValidateDelete(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: "fleet", Name: "collector"},
		})

		Expect(apierrors.IsForbidden(err)).To(BeTrue())
		Expect(reader.continues).To(Equal([]string{"", "next"}))
	})

	It("fails closed when AddOns cannot be listed", func(ctx SpecContext) {
		validator := &AddOnClassValidator{Reader: &pagedReader{err: errors.New("storage is unavailable")}}

		_, err := validator.ValidateDelete(ctx, &api.AddOnClass{
			ObjectMeta: metav1.ObjectMeta{Namespace: "fleet", Name: "collector"},
		})

		Expect(apierrors.IsInternalError(err)).To(BeTrue())
	})
})
