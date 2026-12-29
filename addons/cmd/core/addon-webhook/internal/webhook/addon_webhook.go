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
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/cluster-inventory-api/addons/internal/classref"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

// AddOnValidator keeps a change of spec.classRef from handing an AddOn to
// another manager. The installation would otherwise be left behind by its
// previous manager.
type AddOnValidator struct {
	// Reader reads the API server directly. A stale cache could hide the
	// manager that currently serves a class.
	Reader client.Reader
}

var _ admission.Validator[*api.AddOn] = &AddOnValidator{}

// +kubebuilder:webhook:path=/validate-multicluster-x-k8s-io-v1alpha1-addon,mutating=false,failurePolicy=fail,sideEffects=None,matchPolicy=Equivalent,timeoutSeconds=10,groups=multicluster.x-k8s.io,resources=addons,verbs=update,versions=v1alpha1,name=addon-update.multicluster.x-k8s.io,admissionReviewVersions=v1
// +kubebuilder:rbac:groups=multicluster.x-k8s.io,resources=addonclasses,verbs=get

// SetupWithManager registers the validator with the webhook server of the manager.
func (v *AddOnValidator) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &api.AddOn{}).WithValidator(v).Complete()
}

// ValidateCreate accepts every new AddOn. A new AddOn has no manager yet.
func (v *AddOnValidator) ValidateCreate(context.Context, *api.AddOn) (admission.Warnings, error) {
	return nil, nil
}

// ValidateUpdate rejects a classRef that selects a class of another manager,
// a missing class or a terminating class.
func (v *AddOnValidator) ValidateUpdate(ctx context.Context, oldAddOn, newAddOn *api.AddOn) (admission.Warnings, error) {
	oldKey := classref.Key(oldAddOn)
	newKey := classref.Key(newAddOn)
	if oldKey == newKey {
		return nil, nil
	}

	classRef := field.NewPath("spec", "classRef")
	oldClass := &api.AddOnClass{}
	if err := v.Reader.Get(ctx, oldKey, oldClass); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, invalidAddOn(newAddOn, field.Forbidden(classRef,
				fmt.Sprintf("cannot change classRef while the current AddOnClass %s does not exist", oldKey)))
		}
		return nil, apierrors.NewInternalError(fmt.Errorf("read AddOnClass %s: %w", oldKey, err))
	}
	newClass := &api.AddOnClass{}
	if err := v.Reader.Get(ctx, newKey, newClass); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, invalidAddOn(newAddOn, field.NotFound(classRef, newKey.String()))
		}
		return nil, apierrors.NewInternalError(fmt.Errorf("read AddOnClass %s: %w", newKey, err))
	}

	if oldClass.Spec.Manager.Name != newClass.Spec.Manager.Name {
		return nil, invalidAddOn(newAddOn, field.Forbidden(classRef,
			"cannot select an AddOnClass that is served by a different manager"))
	}
	if !newClass.DeletionTimestamp.IsZero() {
		return nil, invalidAddOn(newAddOn, field.Forbidden(classRef, "cannot select a terminating AddOnClass"))
	}
	return nil, nil
}

// ValidateDelete accepts every deletion. The manager's finalizer protects the
// installation.
func (v *AddOnValidator) ValidateDelete(context.Context, *api.AddOn) (admission.Warnings, error) {
	return nil, nil
}

func invalidAddOn(addon *api.AddOn, err *field.Error) error {
	return apierrors.NewInvalid(api.AddOnSchemeGroupVersionKind.GroupKind(), addon.Name, field.ErrorList{err})
}
