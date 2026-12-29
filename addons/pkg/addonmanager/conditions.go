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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

// Condition reasons reported by the AddOn manager.
const (
	reasonAccepted           = "Accepted"
	reasonResolved           = "Resolved"
	reasonPending            = "Pending"
	reasonClassNotFound      = "ClassNotFound"
	reasonDeleting           = "Deleting"
	reasonInvalidParameters  = "InvalidParameters"
	reasonProfileUnavailable = "ProfileUnavailable"
	reasonInvalidAccess      = "InvalidAccess"
	reasonConnecting         = "Connecting"
	reasonReconnecting       = "Reconnecting"
	reasonReadFailed         = "ReadFailed"
	reasonApplied            = "InstallationApplied"
	reasonNotApplied         = "NotApplied"
	reasonApplyFailed        = "ApplyFailed"
	reasonOwnershipConflict  = "OwnershipConflict"
	reasonUpToDate           = "InstallationUpToDate"
	reasonUpdating           = "Updating"
	reasonDriftDetected      = "DriftDetected"
	reasonCleanupBlocked     = "CleanupBlocked"
	reasonAvailable          = "InstallationAvailable"
	reasonUnavailable        = "Unavailable"
)

// addOnConditionTypes lists the standard AddOn conditions in the order in
// which they are written.
var addOnConditionTypes = []string{
	api.AddOnAccepted,
	api.AddOnClusterProfileResolved,
	api.AddOnParametersResolved,
	api.AddOnApplied,
	api.AddOnUpToDate,
	api.AddOnAvailable,
}

// conditionState is the status, reason and message of one condition.
type conditionState struct {
	status  metav1.ConditionStatus
	reason  string
	message string
}

// condition builds the API condition for the given type and generation.
func (s conditionState) condition(conditionType string, generation int64) metav1.Condition {
	return metav1.Condition{
		Type:               conditionType,
		Status:             s.status,
		Reason:             s.reason,
		Message:            s.message,
		ObservedGeneration: generation,
	}
}

// conditionSet collects the conditions to report, keyed by condition type.
type conditionSet map[string]conditionState

// allTrue reports whether every collected condition is True.
func (s conditionSet) allTrue() bool {
	for _, state := range s {
		if state.status != metav1.ConditionTrue {
			return false
		}
	}
	return true
}

// setInstallation records what a driver observed on the target.
func (s conditionSet) setInstallation(observation Observation) {
	s[api.AddOnApplied] = observed(observation.Applied,
		conditionState{metav1.ConditionTrue, reasonApplied, "Installation applied"},
		conditionState{metav1.ConditionFalse, reasonNotApplied, "Installation is not applied"})
	s[api.AddOnUpToDate] = observed(observation.UpToDate,
		conditionState{metav1.ConditionTrue, reasonUpToDate, "Installation current"},
		conditionState{metav1.ConditionFalse, reasonUpdating, "Installation is updating"})
	s[api.AddOnAvailable] = availability(observation.Available)
	if observation.Prune {
		s[api.AddOnUpToDate] = conditionState{metav1.ConditionFalse, reasonUpdating,
			"Retiring resources from the previous revision"}
	}
	if observation.Drifted {
		s[api.AddOnUpToDate] = conditionState{metav1.ConditionFalse, reasonDriftDetected,
			"Managed resources differ from the request"}
	}
}

// availability reports the usability that a driver observed.
func availability(status metav1.ConditionStatus) conditionState {
	return observed(status,
		conditionState{metav1.ConditionTrue, reasonAvailable, "Installation usable"},
		conditionState{metav1.ConditionFalse, reasonUnavailable, "Installation is not usable"})
}

// observed selects the state for an observed status. A status other than
// True or False means that the driver has no evidence yet.
func observed(status metav1.ConditionStatus, positive, negative conditionState) conditionState {
	switch status {
	case metav1.ConditionTrue:
		return positive
	case metav1.ConditionFalse:
		return negative
	default:
		return conditionState{metav1.ConditionUnknown, reasonPending, "Waiting for evidence from the current target"}
	}
}
