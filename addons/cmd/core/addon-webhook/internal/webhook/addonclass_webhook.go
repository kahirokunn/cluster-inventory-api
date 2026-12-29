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
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/cluster-inventory-api/addons/internal/classref"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

// AddOnClassValidator rejects the deletion of an AddOnClass that an AddOn
// still selects. It answers before a manager has added its finalizer.
type AddOnClassValidator struct {
	// Reader reads the API server directly. A stale cache must not make a
	// class in use appear unreferenced.
	Reader client.Reader
}

var _ admission.Validator[*api.AddOnClass] = &AddOnClassValidator{}

// +kubebuilder:webhook:path=/validate-multicluster-x-k8s-io-v1alpha1-addonclass,mutating=false,failurePolicy=fail,sideEffects=None,matchPolicy=Equivalent,timeoutSeconds=10,groups=multicluster.x-k8s.io,resources=addonclasses,verbs=delete,versions=v1alpha1,name=addonclass-delete.multicluster.x-k8s.io,admissionReviewVersions=v1
// +kubebuilder:rbac:groups=multicluster.x-k8s.io,resources=addons,verbs=list

// SetupWithManager registers the validator with the webhook server of the manager.
func (v *AddOnClassValidator) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &api.AddOnClass{}).WithValidator(v).Complete()
}

// ValidateCreate accepts every new AddOnClass.
func (v *AddOnClassValidator) ValidateCreate(context.Context, *api.AddOnClass) (admission.Warnings, error) {
	return nil, nil
}

// ValidateUpdate accepts every update. The CRD schema keeps spec.manager immutable.
func (v *AddOnClassValidator) ValidateUpdate(context.Context, *api.AddOnClass, *api.AddOnClass) (admission.Warnings, error) {
	return nil, nil
}

// ValidateDelete rejects the deletion while an AddOn in any namespace selects
// the class, including pending and terminating AddOns.
func (v *AddOnClassValidator) ValidateDelete(ctx context.Context, class *api.AddOnClass) (admission.Warnings, error) {
	target := client.ObjectKeyFromObject(class)
	addon, err := classref.FirstSelecting(ctx, v.Reader, target)
	if err != nil {
		return nil, apierrors.NewInternalError(
			fmt.Errorf("list AddOns to validate the deletion of AddOnClass %s: %w", target, err))
	}
	if addon != nil {
		return nil, apierrors.NewForbidden(api.AddOnClassSchemeGroupVersionResource.GroupResource(),
			class.Name, fmt.Errorf("AddOn %s/%s still selects this class", addon.Namespace, addon.Name))
	}
	return nil, nil
}
