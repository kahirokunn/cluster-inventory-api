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

package certmanager

import (
	"context"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	install "sigs.k8s.io/cluster-inventory-api/addons/internal/installation"
	manager "sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
)

// inUse must include cluster-scoped ClusterIssuers as well as namespaced
// objects in every namespace. A failed list cannot establish safe removal.
func inUse(ctx context.Context, scope manager.Scope, crds install.Bundle) (bool, error) {
	for _, crd := range crds {
		current, err := install.Get(ctx, scope, crd)
		if err != nil {
			return true, err
		}
		if current == nil {
			continue
		}
		group, _, _ := unstructured.NestedString(crd.Object, "spec", "group")
		kind, _, _ := unstructured.NestedString(crd.Object, "spec", "names", "kind")
		list := &unstructured.UnstructuredList{}
		list.SetAPIVersion(group + "/v1")
		list.SetKind(kind + "List")
		if err := scope.Target.List(ctx, list, client.Limit(1)); err != nil {
			return true, err
		}
		if len(list.Items) > 0 {
			return true, nil
		}
	}
	return false, nil
}

// A second AddOn rejected by preflight owns nothing. It must be deletable
// even while the existing installation is issuing certificates.
func (d *Driver) hasInstallation(ctx context.Context, scope manager.Scope) (bool, error) {
	for _, obj := range d.versions[currentVersion] {
		current, err := install.Get(ctx, scope, obj)
		if err != nil {
			return false, err
		}
		if current != nil && install.Owns(scope, current) {
			return true, nil
		}
	}
	return false, nil
}

// Delete implements addonmanager.Driver. Custom resources of cert-manager
// block the removal, because deleting the CRDs would delete them as well.
func (d *Driver) Delete(ctx context.Context, scope manager.Scope) (manager.Cleanup, error) {
	found, err := d.hasInstallation(ctx, scope)
	if err != nil {
		return manager.CleanupBlocked, err
	}
	if !found {
		return manager.CleanupRemoved, nil
	}
	var crds, objects, generated install.Bundle
	for _, obj := range d.versions[currentVersion] {
		switch obj.GetKind() {
		case crdKind:
			crds = append(crds, obj)
		case "Lease", "Secret":
			generated = append(generated, obj)
		default:
			objects = append(objects, obj)
		}
	}
	if used, err := inUse(ctx, scope, crds); used {
		return manager.CleanupBlocked, err
	}
	if err := recoverCA(ctx, scope); err != nil {
		return manager.CleanupBlocked, err
	}
	if state, err := objects.Delete(ctx, scope); state != manager.CleanupRemoved {
		return state, err
	}
	if used, err := inUse(ctx, scope, crds); used {
		return manager.CleanupBlocked, err
	}
	if state, err := crds.Delete(ctx, scope); state != manager.CleanupRemoved {
		return state, err
	}
	return generated.Delete(ctx, scope)
}
