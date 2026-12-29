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
	"context"
	"errors"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"sigs.k8s.io/cluster-inventory-api/addons/internal/classref"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

// AddOnClassReconciler reports whether this manager accepts an AddOnClass and
// keeps the class from being deleted while AddOns still select it.
type AddOnClassReconciler struct {
	// Client reads the inventory cluster through the manager's cache.
	client.Client
	// APIReader reads the inventory cluster directly. It confirms that a
	// class is unused before its protection is released.
	APIReader client.Reader

	// ManagerName is the AddOnClass.spec.manager.name served by this manager.
	ManagerName string
	// Driver validates the shared parameters of a class.
	Driver Driver
}

// +kubebuilder:rbac:groups=multicluster.x-k8s.io,resources=addonclasses,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=multicluster.x-k8s.io,resources=addonclasses/status,verbs=patch
// +kubebuilder:rbac:groups=multicluster.x-k8s.io,resources=addons,verbs=get;list;watch

// SetupWithManager registers the controller with the manager of the inventory
// cluster. SetupIndexes must have been called for the same manager.
func (r *AddOnClassReconciler) SetupWithManager(mgr ctrl.Manager, opts controller.Options) error {
	if r.Client == nil || r.APIReader == nil || r.Driver == nil {
		return errors.New("client, API reader and driver are required")
	}
	if err := ValidateManagerName(r.ManagerName); err != nil {
		return err
	}

	parameters := &unstructured.Unstructured{}
	parameters.SetGroupVersionKind(r.Driver.ParametersKind())

	return ctrl.NewControllerManagedBy(mgr).
		Named("addonclass").
		For(&api.AddOnClass{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		// Creation, deletion and a change of classRef alter which classes are in use.
		Watches(&api.AddOn{}, enqueueClassOfAddOn(), builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		// Parameters can be of any kind, including kinds without a generation.
		Watches(parameters, enqueueClassesForParameters(r.Client)).
		WithOptions(withControllerDefaults(opts)).
		Complete(r)
}

// Reconcile reports the acceptance of one AddOnClass and maintains its
// protection finalizer.
func (r *AddOnClassReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	class := &api.AddOnClass{}
	if err := r.Get(ctx, req.NamespacedName, class); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if class.Spec.Manager.Name != r.ManagerName {
		return ctrl.Result{}, nil
	}

	_, accepted, err := acceptClass(ctx, r.Client, r.Driver, class)
	if err != nil {
		return ctrl.Result{}, err
	}
	base := class.DeepCopy()
	if meta.SetStatusCondition(&class.Status.Conditions, accepted.condition(api.AddOnAccepted, class.Generation)) {
		if err := r.Status().Patch(ctx, class, client.MergeFrom(base)); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}

	return ctrl.Result{}, r.reconcileProtection(ctx, class)
}

// finalizer returns the finalizer that protects a class of this manager.
func (r *AddOnClassReconciler) finalizer() string {
	return r.ManagerName + "/class-protection"
}

// reconcileProtection keeps the finalizer on a class for as long as an AddOn
// selects it.
func (r *AddOnClassReconciler) reconcileProtection(ctx context.Context, class *api.AddOnClass) error {
	key := client.ObjectKeyFromObject(class)
	// One match is enough to know that the class is in use.
	var uses api.AddOnList
	if err := r.List(ctx, &uses, client.MatchingFields{classIndex: key.String()}, client.Limit(1)); err != nil {
		return err
	}

	base := class.DeepCopy()
	switch {
	case len(uses.Items) > 0 && class.DeletionTimestamp.IsZero():
		if !controllerutil.AddFinalizer(class, r.finalizer()) {
			return nil
		}
	case len(uses.Items) == 0 && controllerutil.ContainsFinalizer(class, r.finalizer()):
		// Confirm the cache miss against the API before releasing protection.
		selecting, err := classref.FirstSelecting(ctx, r.APIReader, key)
		if err != nil || selecting != nil {
			return err
		}
		controllerutil.RemoveFinalizer(class, r.finalizer())
	default:
		return nil
	}
	patch := client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})
	return client.IgnoreNotFound(r.Patch(ctx, class, patch))
}
