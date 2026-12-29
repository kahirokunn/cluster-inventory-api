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

// Package installation manages the Kubernetes resources owned by one AddOn on
// its current target. Owner references cannot span API servers.
package installation

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/util/csaupgrade"
	"sigs.k8s.io/controller-runtime/pkg/client"

	manager "sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
)

// Resource is one Kubernetes object of an installation.
type Resource = unstructured.Unstructured

// Bundle is the ordered set of objects that make up an installation. Objects
// are applied in order and removed in reverse order.
type Bundle []*Resource

const (
	// Owner is the annotation that records the UID of the AddOn that owns an
	// object on the target.
	Owner = "multicluster.x-k8s.io/addon-uid"
	// revision is the annotation that records the hash of the requested object.
	revision = "multicluster.x-k8s.io/addon-revision"
)

// Ref returns an object that carries only the identity of a resource. It is
// enough to read or delete the resource.
func Ref(apiVersion, kind, namespace, name string) *Resource {
	ref := &Resource{}
	ref.SetAPIVersion(apiVersion)
	ref.SetKind(kind)
	ref.SetNamespace(namespace)
	ref.SetName(name)
	return ref
}

// Find returns the first object of the given kind, or nil when the bundle
// has none.
func (b Bundle) Find(kind string) *Resource {
	for _, obj := range b {
		if obj.GetKind() == kind {
			return obj
		}
	}
	return nil
}

// Containers returns the containers of the pod template of a workload. The
// returned maps belong to the workload and may be modified in place.
func Containers(workload *Resource) ([]map[string]any, error) {
	return podTemplateList(workload, "containers")
}

// Container returns the named container of the pod template of a workload.
// The returned map belongs to the workload and may be modified in place.
func Container(workload *Resource, name string) (map[string]any, error) {
	return podTemplateItem(workload, "containers", name)
}

// Volume returns the named volume of the pod template of a workload. The
// returned map belongs to the workload and may be modified in place.
func Volume(workload *Resource, name string) (map[string]any, error) {
	return podTemplateItem(workload, "volumes", name)
}

func podTemplateList(workload *Resource, field string) ([]map[string]any, error) {
	value, found, err := unstructured.NestedFieldNoCopy(workload.Object, "spec", "template", "spec", field)
	if err != nil {
		return nil, err
	}
	list, ok := value.([]any)
	if !found || !ok {
		return nil, fmt.Errorf("%s %s has no pod template %s", workload.GetKind(), workload.GetName(), field)
	}
	items := make([]map[string]any, 0, len(list))
	for _, entry := range list {
		item, ok := entry.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s %s has a malformed entry in its pod template %s",
				workload.GetKind(), workload.GetName(), field)
		}
		items = append(items, item)
	}
	return items, nil
}

func podTemplateItem(workload *Resource, field, name string) (map[string]any, error) {
	items, err := podTemplateList(workload, field)
	if err != nil {
		return nil, err
	}
	for _, item := range items {
		if item["name"] == name {
			return item, nil
		}
	}
	return nil, fmt.Errorf("%s %s has no entry %q in its pod template %s",
		workload.GetKind(), workload.GetName(), name, field)
}

// Read decodes the pinned Kubernetes manifests shipped with a manager.
func Read(src io.Reader) (Bundle, error) {
	dec := yaml.NewYAMLOrJSONDecoder(src, 4096)
	var result Bundle
	for {
		var obj Resource
		err := dec.Decode(&obj)
		if errors.Is(err, io.EOF) {
			return result, nil
		}
		if err != nil {
			return nil, err
		}
		if obj.Object == nil {
			continue
		}
		if obj.GetName() == "" || obj.GetKind() == "" || obj.GetAPIVersion() == "" {
			return nil, errors.New("manifest missing name or kind")
		}
		result = append(result, &obj)
	}
}

// Spec decodes the spec of a parameters object into dst. A nil object leaves
// dst unchanged.
func Spec(from *Resource, dst any) error {
	if from == nil {
		return nil
	}
	data, err := json.Marshal(from.Object["spec"])
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dst)
}

// Mark records the owning AddOn and the revision of the request on every
// object of the bundle.
func (b Bundle) Mark(scope manager.Scope) {
	for _, obj := range b {
		annotations := obj.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		content, _ := json.Marshal(obj.Object)
		annotations[revision] = fmt.Sprintf("%x", sha256.Sum256(content))
		annotations[Owner] = string(scope.AddOn.UID)
		obj.SetAnnotations(annotations)
	}
}

// Owns reports whether the AddOn of the scope owns the object.
func Owns(scope manager.Scope, current client.Object) bool {
	return scope.AddOn.UID != "" && current.GetAnnotations()[Owner] == string(scope.AddOn.UID)
}

// Unowned reports whether no AddOn has recorded itself as the owner of the
// object.
func Unowned(obj client.Object) bool {
	return obj.GetAnnotations()[Owner] == ""
}

// Adopt records the AddOn of the scope as the owner of an existing object and
// removes the given annotations from it. The write fails when the object
// changed after it was read. The caller decides whether the object may be
// adopted. An object of another owner is never taken over.
func Adopt(ctx context.Context, scope manager.Scope, current *Resource, drop ...string) error {
	if !Unowned(current) && !Owns(scope, current) {
		return manager.ErrOwnershipConflict
	}
	patch := client.MergeFromWithOptions(current.DeepCopy(), client.MergeFromWithOptimisticLock{})
	annotations := current.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[Owner] = string(scope.AddOn.UID)
	for _, key := range drop {
		delete(annotations, key)
	}
	current.SetAnnotations(annotations)
	return scope.Target.Patch(ctx, current, patch)
}

// Get reads the current state of a desired object from the target. It returns
// nil when the object does not exist.
func Get(ctx context.Context, scope manager.Scope, desired *Resource) (*Resource, error) {
	current := &Resource{}
	current.SetGroupVersionKind(desired.GroupVersionKind())
	err := scope.Target.Get(ctx, client.ObjectKeyFromObject(desired), current)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return current, nil
}

// Contains compares the requested fields, allowing the API server to default
// additional fields. A list mismatch needs an SSA check for associative lists.
func Contains(actual, desired any) bool {
	switch want := desired.(type) {
	case map[string]any:
		have, ok := actual.(map[string]any)
		if !ok {
			return false
		}
		for key, value := range want {
			if !Contains(have[key], value) {
				return false
			}
		}
		return true
	case []any:
		have, ok := actual.([]any)
		if !ok || len(have) != len(want) {
			return false
		}
		for i, value := range want {
			if !Contains(have[i], value) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(actual, desired)
	}
}

// A sidecar, extra port or other map-list entry can belong to another
// writer. Let the API server apply the schema's merge rules without writing
// when the revision is current but a structural comparison is inconclusive.
func matches(ctx context.Context, scope manager.Scope, current, obj *Resource) (bool, error) {
	if current == nil || !current.GetDeletionTimestamp().IsZero() || !Owns(scope, current) {
		return false, nil
	}
	// Both selectors are atomic. An extra requirement can remove every
	// endpoint or prevent replacement Pods from being scheduled.
	var selector []string
	switch obj.GetKind() {
	case "Service":
		selector = []string{"spec", "selector"}
	case "Deployment":
		selector = []string{"spec", "template", "spec", "nodeSelector"}
	}
	if selector != nil {
		want, specified, _ := unstructured.NestedFieldNoCopy(obj.Object, selector...)
		have, _, _ := unstructured.NestedFieldNoCopy(current.Object, selector...)
		if specified && !reflect.DeepEqual(have, want) {
			return false, nil
		}
	}
	if Contains(current.Object, obj.Object) {
		return true, nil
	}
	if current.GetAnnotations()[revision] != obj.GetAnnotations()[revision] {
		return false, nil
	}
	projected, err := apply(ctx, scope, current, obj, client.DryRunAll)
	if err != nil {
		return false, err
	}
	original := current.DeepCopy()
	original.SetManagedFields(nil)
	projected.SetManagedFields(nil)
	return reflect.DeepEqual(original.Object, projected.Object), nil
}

// apply sends the request for obj as a server-side apply on top of the
// current object and returns what was sent, updated with the answer of the
// API server. The dry run in matches and the write in Ensure both go through
// it, so the comparison sees exactly what Ensure would write. The UID and
// the resource version of the current object are preconditions, so the
// request never reaches an object that has replaced it.
func apply(ctx context.Context, scope manager.Scope, current, obj *Resource,
	opts ...client.ApplyOption) (*Resource, error) {
	patch := obj.DeepCopy()
	patch.SetUID(current.GetUID())
	patch.SetResourceVersion(current.GetResourceVersion())
	opts = append([]client.ApplyOption{client.ForceOwnership, client.FieldOwner(scope.ManagerName)}, opts...)
	return patch, scope.Target.Apply(ctx, client.ApplyConfigurationFromUnstructured(patch), opts...)
}

// Pair holds a desired object together with the object that was read from the
// target.
type Pair struct {
	// Desired is the requested object.
	Desired *Resource
	// Current is the object on the target. It is nil when the target has none.
	Current *Resource
}

// Check reads every desired object from the target and observes it,
// distinguishing a changed request from drift.
func (b Bundle) Check(ctx context.Context, scope manager.Scope) (manager.Observation, error) {
	pairs := make([]Pair, 0, len(b))
	for _, obj := range b {
		current, err := Get(ctx, scope, obj)
		if err != nil {
			return manager.Observation{}, err
		}
		pairs = append(pairs, Pair{Desired: obj, Current: current})
	}
	return Compare(ctx, scope, pairs)
}

// Compare does the work of Bundle.Check for objects that the caller has
// already read from the target, without reading them again.
func Compare(ctx context.Context, scope manager.Scope, pairs []Pair) (manager.Observation, error) {
	obs := manager.Observation{Applied: metav1.ConditionTrue, UpToDate: metav1.ConditionTrue}
	for _, pair := range pairs {
		equal, err := matches(ctx, scope, pair.Current, pair.Desired)
		if err != nil {
			return manager.Observation{}, err
		}
		if !equal {
			obs.Applied = metav1.ConditionFalse
			obs.UpToDate = metav1.ConditionFalse
			current := pair.Current
			if current != nil && current.GetAnnotations()[revision] == pair.Desired.GetAnnotations()[revision] {
				obs.Drifted = true
			}
		}
	}
	return obs, nil
}

// Ensure creates or updates every object of the bundle in order.
func (b Bundle) Ensure(ctx context.Context, scope manager.Scope) error {
	for _, obj := range b {
		if err := Ensure(ctx, scope, obj); err != nil {
			return fmt.Errorf("reconcile %s %s: %w", obj.GetKind(), obj.GetName(), err)
		}
	}
	return nil
}

// Ensure creates the object or brings an object owned by the AddOn in line
// with the request. It refuses to touch an object of another owner.
func Ensure(ctx context.Context, scope manager.Scope, obj *Resource) error {
	current, err := Get(ctx, scope, obj)
	if err != nil {
		return err
	}
	if !Owns(scope, obj) {
		return errors.New("missing AddOn identity")
	}
	if current == nil {
		return scope.Target.Create(ctx, obj.DeepCopy(), client.FieldOwner(scope.ManagerName))
	}
	if !Owns(scope, current) {
		return manager.ErrOwnershipConflict
	}
	if !current.GetDeletionTimestamp().IsZero() {
		return errors.New("resource is terminating")
	}
	if equal, err := matches(ctx, scope, current, obj); err != nil || equal {
		return err
	}
	// POST is create-only, so an object racing the first GET can never be
	// adopted. Transfer only our own Create field set to Apply before the
	// first update so SSA can prune fields omitted by a later revision.
	migration, err := csaupgrade.UpgradeManagedFieldsPatch(current, sets.New(scope.ManagerName), scope.ManagerName)
	if err != nil {
		return err
	}
	if migration != nil {
		if err := scope.Target.Patch(ctx, current, client.RawPatch(types.JSONPatchType, migration)); err != nil {
			return err
		}
	}
	_, err = apply(ctx, scope, current, obj)
	return err
}

// RevisionName returns the name of the ConfigMap that holds one revision of a
// configuration. Every revision gets its own ConfigMap, named after the base
// name and the digest of its content.
func RevisionName(base, digest string) string {
	return base + "-" + digest[:16]
}

// OldConfigRevisions returns the ConfigMap revisions of key that the AddOn of
// the scope owns and that carry the labels, except the active one.
func OldConfigRevisions(ctx context.Context, scope manager.Scope, key client.ObjectKey,
	labels client.MatchingLabels, active string) (Bundle, error) {
	revisions, err := configRevisions(ctx, scope, key, labels)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(revisions, func(revision *Resource) bool { return revision.GetName() == active }), nil
}

// AllConfigRevisions returns every ConfigMap revision of key that the AddOn of
// the scope owns, including the active one and revisions whose labels have
// been removed. Deletion uses it to leave nothing behind.
func AllConfigRevisions(ctx context.Context, scope manager.Scope, key client.ObjectKey) (Bundle, error) {
	return configRevisions(ctx, scope, key)
}

// configRevisions lists the ConfigMaps in the namespace of key and returns
// those that are named as a revision of key and owned by the AddOn of the
// scope. Only metadata is needed to determine ownership.
func configRevisions(ctx context.Context, scope manager.Scope, key client.ObjectKey,
	opts ...client.ListOption) (Bundle, error) {
	var configs metav1.PartialObjectMetadataList
	configs.APIVersion = "v1"
	configs.Kind = "ConfigMapList"
	opts = append([]client.ListOption{client.InNamespace(key.Namespace)}, opts...)
	if err := scope.Target.List(ctx, &configs, opts...); err != nil {
		return nil, err
	}
	var revisions Bundle
	for i := range configs.Items {
		config := &configs.Items[i]
		if strings.HasPrefix(config.Name, key.Name+"-") && Owns(scope, config) {
			revisions = append(revisions, Ref("v1", "ConfigMap", key.Namespace, config.Name))
		}
	}
	return revisions, nil
}

// Remove uses both preconditions to avoid deleting an object that was replaced
// or transferred after inspection. Completion requires a subsequent read.
func Remove(ctx context.Context, scope manager.Scope, current client.Object) error {
	if !Owns(scope, current) {
		return errors.New("refusing to delete an unowned resource")
	}
	if !current.GetDeletionTimestamp().IsZero() {
		return nil
	}
	uid, rv := current.GetUID(), current.GetResourceVersion()
	return client.IgnoreNotFound(scope.Target.Delete(ctx, current, client.PropagationPolicy(metav1.DeletePropagationForeground),
		client.Preconditions{UID: &uid, ResourceVersion: &rv}))
}

// Delete removes the objects of the bundle that the AddOn owns, in reverse
// order, and reports whether any of them still exists.
func (b Bundle) Delete(ctx context.Context, scope manager.Scope) (manager.Cleanup, error) {
	state := manager.CleanupRemoved
	for i := len(b) - 1; i >= 0; i-- {
		current, err := Get(ctx, scope, b[i])
		if err != nil {
			return manager.CleanupBlocked, err
		}
		if current == nil || !Owns(scope, current) {
			continue
		}
		if err := Remove(ctx, scope, current); err != nil {
			return manager.CleanupBlocked, err
		}
		state = manager.CleanupRemoving
	}
	return state, nil
}

// Rollout reports whether a Deployment has finished rolling out. It checks
// for old replicas separately from availability.
func Rollout(deployment *appsv1.Deployment) bool {
	spec, status := deployment.Spec, deployment.Status
	return spec.Replicas != nil && status.ObservedGeneration >= deployment.Generation &&
		status.UpdatedReplicas == *spec.Replicas && status.Replicas == *spec.Replicas &&
		(status.TerminatingReplicas == nil || *status.TerminatingReplicas == 0)
}

// Settled reports whether a Deployment has finished rolling out and every
// replica is available.
func Settled(deployment *appsv1.Deployment) bool {
	return Rollout(deployment) && deployment.Status.AvailableReplicas == *deployment.Spec.Replicas
}

// Condition converts a boolean into a condition status.
func Condition(ok bool) metav1.ConditionStatus {
	if ok {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}
