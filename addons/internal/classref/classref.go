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

// Package classref resolves the AddOnClass that an AddOn selects. The AddOn
// managers and the admission webhook share it, so that both answer the
// question of which AddOns select a class in the same way.
package classref

import (
	"cmp"
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"

	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

// pageSize bounds each page of the AddOn list that looks for the AddOns that
// select a class.
const pageSize = 500

// Key returns the AddOnClass that an AddOn selects. An omitted namespace
// means the namespace of the AddOn.
func Key(addon *api.AddOn) client.ObjectKey {
	ref := addon.Spec.ClassRef
	return client.ObjectKey{Namespace: cmp.Or(ref.Namespace, addon.Namespace), Name: string(ref.Name)}
}

// FirstSelecting lists the AddOns of every namespace, page by page, and
// returns the first one that selects the class. It returns nil when no AddOn
// selects the class. Pass a reader that reads the API server directly: a
// stale cache must not make a class in use appear unreferenced.
func FirstSelecting(ctx context.Context, reader client.Reader, class client.ObjectKey) (*api.AddOn, error) {
	opts := &client.ListOptions{Limit: pageSize}
	for {
		var addons api.AddOnList
		if err := reader.List(ctx, &addons, opts); err != nil {
			return nil, err
		}
		for i := range addons.Items {
			if Key(&addons.Items[i]) == class {
				return &addons.Items[i], nil
			}
		}
		if addons.Continue == "" {
			return nil, nil
		}
		opts.Continue = addons.Continue
	}
}
