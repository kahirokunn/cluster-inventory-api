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
	ctrl "sigs.k8s.io/controller-runtime"
)

// SetupWithManager registers every validator of the AddOn API. The validators
// read the API server directly through the manager's API reader.
func SetupWithManager(mgr ctrl.Manager) error {
	if err := (&AddOnValidator{Reader: mgr.GetAPIReader()}).SetupWithManager(mgr); err != nil {
		return err
	}
	return (&AddOnClassValidator{Reader: mgr.GetAPIReader()}).SetupWithManager(mgr)
}
