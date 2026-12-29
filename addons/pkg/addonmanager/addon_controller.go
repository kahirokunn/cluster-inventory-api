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
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"sigs.k8s.io/cluster-inventory-api/addons/internal/classref"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
	inventory "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
	"sigs.k8s.io/cluster-inventory-api/pkg/access"
)

// statusWriteTimeout bounds a status write on the inventory cluster
// independently of the time already spent on the target.
const statusWriteTimeout = 10 * time.Second

// AddOnReconciler reconciles the AddOns whose AddOnClass selects this manager.
type AddOnReconciler struct {
	// Client reads the inventory cluster through the manager's cache. Enable
	// client.CacheOptions.Unstructured so that parameters are cached as well.
	client.Client
	// APIReader reads the inventory cluster directly. It confirms the current
	// state before an installation is removed.
	APIReader client.Reader
	// Recorder publishes events about AddOns. It is optional.
	Recorder events.EventRecorder

	// ManagerName is the AddOnClass.spec.manager.name served by this manager.
	ManagerName string
	// Driver installs one kind of AddOn.
	Driver Driver
	// Clusters returns the engaged connection to a target cluster.
	Clusters ClusterGetter
	// Providers derives the connection settings that a ClusterProfile requests.
	Providers ConfigBuilder
	// Intervals controls how often targets are polled.
	Intervals Intervals
}

// +kubebuilder:rbac:groups=multicluster.x-k8s.io,resources=addons,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=multicluster.x-k8s.io,resources=addons/status,verbs=patch
// +kubebuilder:rbac:groups=multicluster.x-k8s.io,resources=addonclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=multicluster.x-k8s.io,resources=clusterprofiles,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// SetupWithManager registers the controller with the manager of the inventory
// cluster. SetupIndexes must have been called for the same manager.
func (r *AddOnReconciler) SetupWithManager(mgr ctrl.Manager, opts controller.Options) error {
	if r.Client == nil || r.APIReader == nil || r.Driver == nil || r.Clusters == nil || r.Providers == nil {
		return errors.New("client, API reader, driver, clusters and providers are required")
	}
	if err := ValidateManagerName(r.ManagerName); err != nil {
		return err
	}
	r.Intervals = r.Intervals.withDefaults()

	parameters := &unstructured.Unstructured{}
	parameters.SetGroupVersionKind(r.Driver.ParametersKind())

	return ctrl.NewControllerManagedBy(mgr).
		Named("addon").
		// Status updates written by this controller do not advance the generation.
		For(&api.AddOn{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&api.AddOnClass{}, enqueueAddOnsReferencing(r.Client, classIndex),
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&inventory.ClusterProfile{}, enqueueAddOnsReferencing(r.Client, profileIndex),
			builder.WithPredicates(targetChanged())).
		// Parameters can be of any kind, including kinds without a generation.
		Watches(parameters, enqueueAddOnsForParameters(r.Client)).
		WithOptions(withControllerDefaults(opts)).
		Complete(r)
}

// Reconcile moves one AddOn towards its requested installation.
func (r *AddOnReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	addon := &api.AddOn{}
	if err := r.Get(ctx, req.NamespacedName, addon); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	owned := controllerutil.ContainsFinalizer(addon, r.finalizer())
	if !addon.DeletionTimestamp.IsZero() {
		if !owned {
			return ctrl.Result{}, nil
		}
		if addon.Spec.DeletionPolicy == api.AddOnDeletionPolicyOrphan {
			return ctrl.Result{}, r.removeFinalizer(ctx, addon)
		}
		return r.reconcileDelete(ctx, addon)
	}

	class := &api.AddOnClass{}
	if err := r.Get(ctx, classref.Key(addon), class); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		if !owned {
			return ctrl.Result{}, nil
		}
		return r.patchStatus(ctx, addon, conditionSet{
			api.AddOnAccepted: {metav1.ConditionFalse, reasonClassNotFound, "AddOnClass does not exist"},
		}, r.Intervals.Steady)
	}
	if class.Spec.Manager.Name != r.ManagerName {
		return ctrl.Result{}, nil
	}

	scope := Scope{ManagerName: r.ManagerName, AddOn: addon, Class: class}
	conditions, err := r.resolve(ctx, &scope)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !scope.Resolved {
		return r.reconcileUnresolved(ctx, scope, conditions, owned)
	}

	// Protect the installation before anything is written to the target.
	if !owned || addon.Labels[api.LabelAddOnManagerKey] != r.ManagerName {
		if err := r.claim(ctx, addon); err != nil {
			return ctrl.Result{}, err
		}
	}
	return r.reconcileInstall(ctx, scope, conditions)
}

// finalizer returns the finalizer that protects an installation of this manager.
func (r *AddOnReconciler) finalizer() string {
	return r.ManagerName + "/installation"
}

// claim adds the finalizer and the manager label to the AddOn.
func (r *AddOnReconciler) claim(ctx context.Context, addon *api.AddOn) error {
	base := addon.DeepCopy()
	controllerutil.AddFinalizer(addon, r.finalizer())
	metav1.SetMetaDataLabel(&addon.ObjectMeta, api.LabelAddOnManagerKey, r.ManagerName)
	return r.Patch(ctx, addon, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

// removeFinalizer releases the AddOn for deletion.
func (r *AddOnReconciler) removeFinalizer(ctx context.Context, addon *api.AddOn) error {
	base := addon.DeepCopy()
	controllerutil.RemoveFinalizer(addon, r.finalizer())
	patch := client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})
	return client.IgnoreNotFound(r.Patch(ctx, addon, patch))
}

// resolve reads every reference of the AddOn and fills the scope. The scope
// is resolved when the class is accepted, the target is connected and the
// parameters are valid.
func (r *AddOnReconciler) resolve(ctx context.Context, scope *Scope) (conditionSet, error) {
	conditions := conditionSet{}

	shared, accepted, err := acceptClass(ctx, r.Client, r.Driver, scope.Class)
	if err != nil {
		return nil, err
	}
	scope.Shared = shared
	conditions[api.AddOnAccepted] = accepted

	conditions[api.AddOnClusterProfileResolved], err = r.resolveTarget(ctx, scope)
	if err != nil {
		return nil, err
	}

	conditions[api.AddOnParametersResolved], err = r.resolveParameters(ctx, scope)
	if err != nil {
		return nil, err
	}

	scope.Resolved = conditions.allTrue()
	return conditions, nil
}

// resolveParameters reads the parameters of the AddOn into the scope and
// validates them together with the shared parameters of its class.
func (r *AddOnReconciler) resolveParameters(ctx context.Context, scope *Scope) (conditionState, error) {
	rejected := conditionState{metav1.ConditionFalse, reasonInvalidParameters,
		"Missing, unsupported or invalid AddOn parameters"}
	individual, found, err := getParameters(ctx, r.Client, r.Driver, scope.AddOn.Namespace,
		scope.AddOn.Spec.ParametersRef)
	if err != nil {
		return conditionState{}, err
	}
	scope.Individual = individual
	if !found {
		return rejected, nil
	}
	if err := r.Driver.ValidateAddOn(scope.Shared, scope.Individual); err != nil {
		ctrl.LoggerFrom(ctx).Info("AddOn parameters are invalid", "reason", err.Error())
		return rejected, nil
	}
	return conditionState{metav1.ConditionTrue, reasonResolved, "AddOn parameters resolved"}, nil
}

// resolveTarget reads the ClusterProfile and attaches the connection to its
// cluster. A terminating profile is used for cleanup only.
func (r *AddOnReconciler) resolveTarget(ctx context.Context, scope *Scope) (conditionState, error) {
	profile := &inventory.ClusterProfile{}
	if err := r.Get(ctx, profileKey(scope.AddOn), profile); err != nil {
		if apierrors.IsNotFound(err) {
			return conditionState{metav1.ConditionFalse, reasonProfileUnavailable, "ClusterProfile does not exist"}, nil
		}
		return conditionState{}, err
	}
	terminating := !profile.DeletionTimestamp.IsZero()
	if terminating && scope.AddOn.DeletionTimestamp.IsZero() {
		return conditionState{metav1.ConditionFalse, reasonProfileUnavailable, "ClusterProfile is terminating"}, nil
	}
	scope.Profile = profile

	err := connect(ctx, r.Clusters, r.Providers, scope)
	switch {
	case errors.Is(err, errConnecting):
		return conditionState{metav1.ConditionUnknown, reasonConnecting,
			"Waiting for the connection to the target cluster"}, nil
	case errors.Is(err, errReconnecting):
		return conditionState{metav1.ConditionUnknown, reasonReconnecting,
			"Refreshing the connection to the target cluster"}, nil
	case err != nil:
		// Raw client errors can include proxy credentials or plugin inputs.
		message := "Cannot resolve target access"
		switch {
		case errors.Is(err, access.ErrNoMatchingAccessor):
			message = "No configured provider matches the ClusterProfile"
		case errors.Is(err, access.ErrInvalidProxyURL):
			message = "Cannot parse the ClusterProfile proxy URL"
		case errors.Is(err, access.ErrUnsupportedProxyScheme):
			message = "ClusterProfile proxy scheme must be http, https or socks5"
		}
		ctrl.LoggerFrom(ctx).Info(message, "clusterProfile", client.ObjectKeyFromObject(profile))
		return conditionState{metav1.ConditionFalse, reasonInvalidAccess, message}, nil
	}
	if terminating {
		return conditionState{metav1.ConditionFalse, reasonProfileUnavailable,
			"Using terminating ClusterProfile for cleanup only"}, nil
	}
	return conditionState{metav1.ConditionTrue, reasonResolved, "ClusterProfile resolved"}, nil
}

// reconcileUnresolved reports why the AddOn cannot be installed. An existing
// installation keeps running, so its availability is still observed.
func (r *AddOnReconciler) reconcileUnresolved(ctx context.Context, scope Scope, conditions conditionSet,
	owned bool) (ctrl.Result, error) {
	target := conditions[api.AddOnClusterProfileResolved].reason

	// A target that the provider has not engaged yet cannot be observed, which
	// says nothing about the installation. Keep its last reported conditions
	// for a grace period, so that a restart of the manager does not flip
	// healthy installations to Unknown.
	if target == reasonConnecting && r.withinConnectGrace(scope.AddOn) {
		return r.patchStatus(ctx, scope.AddOn, conditions, r.Intervals.Progress)
	}

	var observation Observation
	if owned && scope.Target != nil {
		current, err := r.Driver.Observe(ctx, scope)
		if err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "Unable to observe the existing installation")
		} else {
			observation.Available = current.Available
		}
	}
	conditions.setInstallation(observation)

	// The provider engages a target shortly after its profile changes.
	after := r.Intervals.Steady
	if target == reasonConnecting || target == reasonReconnecting {
		after = r.Intervals.Progress
	}
	return r.patchStatus(ctx, scope.AddOn, conditions, after)
}

// withinConnectGrace reports whether the target has been connecting for less
// than the grace period. The last transition of the condition is the clock,
// so the answer survives a restart of the manager.
func (r *AddOnReconciler) withinConnectGrace(addon *api.AddOn) bool {
	reported := meta.FindStatusCondition(addon.Status.Conditions, api.AddOnClusterProfileResolved)
	if reported == nil || reported.Reason != reasonConnecting {
		// This reconcile is the first one to see the target connecting.
		return true
	}
	return time.Since(reported.LastTransitionTime.Time) < r.Intervals.ConnectGrace
}

// reconcileInstall observes the installation and applies the request when the
// target differs from it.
func (r *AddOnReconciler) reconcileInstall(ctx context.Context, scope Scope,
	conditions conditionSet) (ctrl.Result, error) {
	observation, err := r.Driver.Observe(ctx, scope)
	if errors.Is(err, ErrOwnershipConflict) {
		conditions.setInstallation(observation)
		return r.reportConflict(ctx, scope.AddOn, conditions, err)
	}
	if err != nil {
		for _, conditionType := range []string{api.AddOnApplied, api.AddOnUpToDate, api.AddOnAvailable} {
			conditions[conditionType] = conditionState{metav1.ConditionUnknown, reasonReadFailed,
				"Cannot verify target installation"}
		}
		return r.fail(ctx, scope.AddOn, conditions, fmt.Errorf("observe installation: %w", err))
	}
	conditions.setInstallation(observation)

	if observation.Applied == metav1.ConditionFalse || observation.Drifted || observation.Prune {
		err := r.Driver.Apply(ctx, scope)
		switch {
		case errors.Is(err, ErrOwnershipConflict):
			return r.reportConflict(ctx, scope.AddOn, conditions, err)
		case errors.Is(err, ErrInvalidConfiguration):
			ctrl.LoggerFrom(ctx).Info("Target rejected the AddOn configuration", "reason", err.Error())
			conditions[api.AddOnAccepted] = conditionState{metav1.ConditionFalse, reasonInvalidParameters,
				"Target rejected the combined configuration for this AddOn"}
			conditions[api.AddOnApplied] = conditionState{metav1.ConditionUnknown, reasonPending,
				"Cannot determine the requested installation"}
			conditions[api.AddOnUpToDate] = conditions[api.AddOnApplied]
			return r.patchStatus(ctx, scope.AddOn, conditions, r.Intervals.Steady)
		case err != nil:
			conditions[api.AddOnApplied] = conditionState{metav1.ConditionFalse, reasonApplyFailed,
				"Could not apply the requested installation"}
			r.warn(scope.AddOn, reasonApplyFailed, "Apply", "Could not apply the requested installation")
			return r.fail(ctx, scope.AddOn, conditions, fmt.Errorf("apply installation: %w", err))
		}
		return r.patchStatus(ctx, scope.AddOn, conditions, r.Intervals.Progress)
	}

	if observation.UpToDate != metav1.ConditionTrue || observation.Available != metav1.ConditionTrue {
		return r.patchStatus(ctx, scope.AddOn, conditions, r.Intervals.Progress)
	}
	return r.patchStatus(ctx, scope.AddOn, conditions, r.Intervals.Steady)
}

// reportConflict reports resources on the target that this AddOn cannot own.
// Resolving the conflict happens on the target and raises no event here, so
// the target is polled.
func (r *AddOnReconciler) reportConflict(ctx context.Context, addon *api.AddOn, conditions conditionSet,
	conflict error) (ctrl.Result, error) {
	ctrl.LoggerFrom(ctx).Info("Cannot manage existing AddOn resources", "reason", conflict.Error())
	conditions[api.AddOnApplied] = conditionState{metav1.ConditionFalse, reasonOwnershipConflict,
		"Cannot establish ownership of installation resources"}
	conditions[api.AddOnUpToDate] = conditionState{metav1.ConditionFalse, reasonNotApplied,
		"Check the existing installation and its ownership"}
	r.warn(addon, reasonOwnershipConflict, "Apply", "Cannot establish ownership of installation resources")
	return r.patchStatus(ctx, addon, conditions, r.Intervals.Blocked)
}

// reconcileDelete removes the installation and releases the finalizer once
// nothing remains on the target.
func (r *AddOnReconciler) reconcileDelete(ctx context.Context, addon *api.AddOn) (ctrl.Result, error) {
	scope := Scope{ManagerName: r.ManagerName, AddOn: addon}
	resolved, err := r.resolveTarget(ctx, &scope)
	if err != nil {
		return ctrl.Result{}, err
	}
	conditions := conditionSet{api.AddOnClusterProfileResolved: resolved}

	state := CleanupBlocked
	available := metav1.ConditionUnknown
	var deleteErr error
	if scope.Target != nil {
		observation, err := r.Driver.Observe(ctx, scope)
		if err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "Unable to observe the installation before cleanup")
		} else {
			available = observation.Available
		}
		// The AddOn may switch to Orphan, or its profile may select a
		// different cluster, while the driver is gathering health evidence.
		confirmed, err := r.confirmCleanup(ctx, &scope)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !confirmed {
			return ctrl.Result{RequeueAfter: r.Intervals.Progress}, nil
		}
		state, deleteErr = r.Driver.Delete(ctx, scope)
	}

	if state == CleanupRemoved && deleteErr == nil {
		confirmed, err := r.confirmCleanup(ctx, &scope)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !confirmed {
			return ctrl.Result{RequeueAfter: r.Intervals.Progress}, nil
		}
		return ctrl.Result{}, r.removeFinalizer(ctx, addon)
	}

	conditions[api.AddOnApplied] = conditionState{metav1.ConditionUnknown, reasonDeleting, "Installation is being deleted"}
	conditions[api.AddOnAvailable] = availability(available)
	after := r.Intervals.Progress
	switch state {
	case CleanupUnknown:
		conditions[api.AddOnUpToDate] = conditionState{metav1.ConditionUnknown, reasonCleanupBlocked,
			"Cannot determine the full cleanup scope"}
	case CleanupRemoving:
		conditions[api.AddOnUpToDate] = conditionState{metav1.ConditionFalse, reasonDeleting,
			"Waiting for managed resources to disappear"}
	default:
		conditions[api.AddOnUpToDate] = conditionState{metav1.ConditionFalse, reasonCleanupBlocked,
			"Cannot verify removal of all managed resources"}
	}
	if state != CleanupRemoving {
		after = r.Intervals.Blocked
		r.warn(addon, reasonCleanupBlocked, "Delete", conditions[api.AddOnUpToDate].message)
	}
	if deleteErr != nil {
		return r.fail(ctx, addon, conditions, fmt.Errorf("delete installation: %w", deleteErr))
	}
	return r.patchStatus(ctx, addon, conditions, after)
}

// confirmCleanup reads the AddOn and its ClusterProfile directly from the API
// server. Removal is irreversible, so it must not act on a cached deletion
// policy or on a target that the profile no longer selects.
func (r *AddOnReconciler) confirmCleanup(ctx context.Context, scope *Scope) (bool, error) {
	addon := &api.AddOn{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(scope.AddOn), addon); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if addon.UID != scope.AddOn.UID || addon.Spec.DeletionPolicy != scope.AddOn.Spec.DeletionPolicy {
		return false, nil
	}
	profile := &inventory.ClusterProfile{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(scope.Profile), profile); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return sameTarget(scope.Profile, profile), nil
}

// warn publishes a warning event about the AddOn.
func (r *AddOnReconciler) warn(addon *api.AddOn, reason, action, note string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(addon, nil, corev1.EventTypeWarning, reason, action, note)
	}
}

// fail records the conditions and returns the error to the controller, which
// retries with a rate limited backoff.
func (r *AddOnReconciler) fail(ctx context.Context, addon *api.AddOn, conditions conditionSet,
	err error) (ctrl.Result, error) {
	if _, patchErr := r.patchStatus(ctx, addon, conditions, 0); patchErr != nil {
		return ctrl.Result{}, errors.Join(err, patchErr)
	}
	return ctrl.Result{}, err
}

// patchStatus writes the changed conditions and schedules the next poll of
// the target.
func (r *AddOnReconciler) patchStatus(ctx context.Context, addon *api.AddOn, conditions conditionSet,
	after time.Duration) (ctrl.Result, error) {
	base := addon.DeepCopy()
	changed := false
	for _, conditionType := range addOnConditionTypes {
		state, ok := conditions[conditionType]
		if !ok {
			continue
		}
		if meta.SetStatusCondition(&addon.Status.Conditions, state.condition(conditionType, addon.Generation)) {
			changed = true
		}
	}
	if !changed {
		return ctrl.Result{RequeueAfter: after}, nil
	}

	// A target timeout should not suppress the status describing it. Keep
	// the inventory write bounded independently of target I/O.
	if errors.Is(ctx.Err(), context.Canceled) {
		return ctrl.Result{}, ctx.Err()
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), statusWriteTimeout)
	defer cancel()
	if err := r.Status().Patch(writeCtx, addon, client.MergeFrom(base)); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{RequeueAfter: after}, nil
}
