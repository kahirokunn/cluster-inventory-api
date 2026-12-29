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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// LabelAddOnManagerKey is optional. On an AddOnClass its value must match spec.manager.name.
const LabelAddOnManagerKey = "multicluster.x-k8s.io/addon-manager"

// Standard AddOn conditions. Accepted is also reported on AddOnClass.
const (
	AddOnAccepted               = "Accepted"
	AddOnClusterProfileResolved = "ClusterProfileResolved"
	AddOnParametersResolved     = "ParametersResolved"
	AddOnApplied                = "Applied"
	AddOnUpToDate               = "UpToDate"
	AddOnAvailable              = "Available"
)

// AddOnClass selects a manager and shared configuration for AddOns.
// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:scope=Namespaced,categories=multicluster
// +kubebuilder:subresource:status
type AddOnClass struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// +required
	Spec AddOnClassSpec `json:"spec"`
	// +kubebuilder:default={conditions: {{type: "Accepted", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}}}
	Status AddOnClassStatus `json:"status,omitempty"`
}

type AddOnClassSpec struct {
	// +required
	// +kubebuilder:validation:XValidation:message="Value is immutable",rule="self == oldSelf"
	Manager       AddOnManager              `json:"manager"`
	ParametersRef *AddOnParametersReference `json:"parametersRef,omitempty"`
}

// AddOnManager identifies a manager by a domain name under its control.
type AddOnManager struct {
	// +required
	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)+$`
	Name string `json:"name"`
}

type AddOnClassStatus struct {
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:default={{type: "Accepted", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}}
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// AddOn requests functionality for one ClusterProfile in the same namespace.
// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:scope=Namespaced,categories=multicluster
// +kubebuilder:subresource:status
type AddOn struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// +required
	Spec AddOnSpec `json:"spec"`
	// +kubebuilder:default={conditions: {{type: "Accepted", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}, {type: "ClusterProfileResolved", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}, {type: "ParametersResolved", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}, {type: "Applied", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}, {type: "UpToDate", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}, {type: "Available", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}}}
	Status AddOnStatus `json:"status,omitempty"`
}

type AddOnSpec struct {
	// +required
	ClassRef AddOnClassReference `json:"classRef"`
	// +required
	// +kubebuilder:validation:XValidation:message="Value is immutable",rule="self == oldSelf"
	ClusterProfileRef AddOnClusterProfileReference `json:"clusterProfileRef"`
	ParametersRef     *AddOnParametersReference    `json:"parametersRef,omitempty"`
	// +kubebuilder:default=Delete
	DeletionPolicy AddOnDeletionPolicy `json:"deletionPolicy,omitempty"`
}

// AddOnClassReference selects a class, defaulting to the AddOn's namespace.
type AddOnClassReference struct {
	// +required
	Name ObjectName `json:"name"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Namespace string `json:"namespace,omitempty"`
}

// AddOnClusterProfileReference selects a ClusterProfile in the AddOn namespace.
type AddOnClusterProfileReference struct {
	// +required
	Name ObjectName `json:"name"`
}

// AddOnParametersReference identifies a namespaced object. An omitted namespace
// resolves to the namespace of the AddOn or AddOnClass containing the reference.
type AddOnParametersReference struct {
	// +required
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^$|^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Group string `json:"group"` // Empty for the core API group.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-zA-Z]([-a-zA-Z0-9]*[a-zA-Z0-9])?$`
	Kind string `json:"kind"`
	// +required
	Name ObjectName `json:"name"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Namespace string `json:"namespace,omitempty"`
}

// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=253
// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
type ObjectName string

// +kubebuilder:validation:Enum=Delete;Orphan
type AddOnDeletionPolicy string

const (
	AddOnDeletionPolicyDelete AddOnDeletionPolicy = "Delete"
	AddOnDeletionPolicyOrphan AddOnDeletionPolicy = "Orphan"
)

// AddOnStatus reports observations for the current target. Each condition's
// observedGeneration refers to the AddOn spec, not to changes in referenced objects.
type AddOnStatus struct {
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:default={{type: "Accepted", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}, {type: "ClusterProfileResolved", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}, {type: "ParametersResolved", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}, {type: "Applied", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}, {type: "UpToDate", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}, {type: "Available", status: "Unknown", reason: "Pending", message: "Waiting for AddOn Manager", lastTransitionTime: "1970-01-01T00:00:00Z"}}
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
type AddOnClassList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AddOnClass `json:"items"`
}

// +kubebuilder:object:root=true
type AddOnList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AddOn `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AddOnClass{}, &AddOnClassList{}, &AddOn{}, &AddOnList{})
}
