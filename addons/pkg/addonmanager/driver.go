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
	"net/http"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
	inventory "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
)

// ErrInvalidConfiguration signals that the target rejected the combined
// configuration. Drivers wrap it in the error they return from Apply.
var ErrInvalidConfiguration = errors.New("invalid installation configuration")

// ErrOwnershipConflict indicates an existing resource that the driver cannot
// adopt. Drivers wrap it in the error they return from Observe or Apply.
var ErrOwnershipConflict = errors.New("installation conflicts with existing resources")

// Driver supplies the work specific to one kind of installation. Validation
// and observation must be read-only. Apply and Delete must tolerate partial
// progress and retries. Errors are logged and returned to the controller, so
// they must never contain credentials or parameter contents.
type Driver interface {
	// ParametersKind returns the kind of the parameter objects that
	// AddOnClasses and AddOns of this manager may reference.
	ParametersKind() schema.GroupVersionKind

	// ValidateClass checks the shared parameters of an AddOnClass. The
	// argument is nil when the class has no parametersRef.
	ValidateClass(shared *unstructured.Unstructured) error

	// ValidateAddOn checks the parameters of one AddOn together with the
	// shared parameters of its class. Either argument may be nil.
	ValidateAddOn(shared, individual *unstructured.Unstructured) error

	// Observe reports the state of the installation on the target without
	// changing it.
	Observe(ctx context.Context, scope Scope) (Observation, error)

	// Apply moves the target towards the requested installation.
	Apply(ctx context.Context, scope Scope) error

	// Delete removes the installation from the target and reports how far
	// the removal has progressed.
	Delete(ctx context.Context, scope Scope) (Cleanup, error)
}

// Scope carries the objects and the target connection for one AddOn. During
// cleanup, or while a reference is unresolved, Class and either parameter
// object may be absent. Drivers must identify their existing installation
// independently of these inputs.
type Scope struct {
	// ManagerName is the AddOnClass.spec.manager.name served by this manager.
	ManagerName string

	// AddOn is the object being reconciled.
	AddOn *api.AddOn
	// Class is the AddOnClass that the AddOn selects.
	Class *api.AddOnClass
	// Profile is the ClusterProfile that selects the target cluster.
	Profile *inventory.ClusterProfile

	// Shared holds the parameters of the AddOnClass.
	Shared *unstructured.Unstructured
	// Individual holds the parameters of the AddOn.
	Individual *unstructured.Unstructured
	// Resolved reports that every reference was read and accepted.
	Resolved bool

	// Target reads and writes the cluster selected by Profile.
	Target client.Client
	// Config holds the connection settings behind Target.
	Config *rest.Config
	// HTTPClient shares the transport of Target with other typed clients.
	HTTPClient *http.Client
}

// Observation distinguishes completion, currency and usability of an
// installation. A zero-valued status means Unknown.
type Observation struct {
	// Applied reports whether every requested resource exists as requested.
	// False requests another idempotent Apply.
	Applied metav1.ConditionStatus
	// UpToDate reports whether the rollout of the request has finished.
	UpToDate metav1.ConditionStatus
	// Available reports whether the installation is usable.
	Available metav1.ConditionStatus
	// Drifted reports that managed resources differ from an unchanged
	// request. It requests another Apply.
	Drifted bool
	// Prune requests another Apply to retire resources from the last revision.
	Prune bool
}

// Cleanup describes the removal progress of the complete installation on the
// current target.
type Cleanup int

const (
	// CleanupUnknown means the driver cannot determine what to remove.
	CleanupUnknown Cleanup = iota
	// CleanupBlocked means removal cannot proceed or cannot be verified.
	CleanupBlocked
	// CleanupRemoving means managed resources are still disappearing.
	CleanupRemoving
	// CleanupRemoved means nothing of the installation remains.
	CleanupRemoved
)
