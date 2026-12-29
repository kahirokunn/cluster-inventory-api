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
	"cmp"
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/cluster-inventory-api/addons/internal/classref"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

// Field indexes used to find the objects that refer to a changed object.
const (
	// classIndex indexes AddOns by the namespace and name of their AddOnClass.
	classIndex = "spec.classRef"
	// profileIndex indexes AddOns by the namespace and name of their ClusterProfile.
	profileIndex = "spec.clusterProfileRef"
	// parametersIndex indexes AddOns and AddOnClasses by the namespace and
	// name of their parameters object.
	parametersIndex = "spec.parametersRef"
)

// SetupIndexes registers the field indexes that the controllers of this
// package rely on. Call it once per manager, before the controllers start.
func SetupIndexes(ctx context.Context, mgr ctrl.Manager) error {
	indexer := mgr.GetFieldIndexer()
	if err := indexer.IndexField(ctx, &api.AddOn{}, classIndex, func(obj client.Object) []string {
		return []string{classref.Key(obj.(*api.AddOn)).String()}
	}); err != nil {
		return err
	}
	if err := indexer.IndexField(ctx, &api.AddOn{}, profileIndex, func(obj client.Object) []string {
		return []string{profileKey(obj.(*api.AddOn)).String()}
	}); err != nil {
		return err
	}
	if err := indexer.IndexField(ctx, &api.AddOn{}, parametersIndex, parametersKeys); err != nil {
		return err
	}
	return indexer.IndexField(ctx, &api.AddOnClass{}, parametersIndex, parametersKeys)
}

// profileKey returns the ClusterProfile that an AddOn selects. The profile
// always lives in the namespace of the AddOn.
func profileKey(addon *api.AddOn) client.ObjectKey {
	return client.ObjectKey{Namespace: addon.Namespace, Name: string(addon.Spec.ClusterProfileRef.Name)}
}

// parametersKey returns the object that a parameters reference selects. An
// omitted namespace means the namespace of the referring object.
func parametersKey(ref *api.AddOnParametersReference, referrerNamespace string) client.ObjectKey {
	return client.ObjectKey{Namespace: cmp.Or(ref.Namespace, referrerNamespace), Name: string(ref.Name)}
}

// parametersKeys is the index function for the parameters reference of an
// AddOn or AddOnClass.
func parametersKeys(obj client.Object) []string {
	var ref *api.AddOnParametersReference
	switch referrer := obj.(type) {
	case *api.AddOn:
		ref = referrer.Spec.ParametersRef
	case *api.AddOnClass:
		ref = referrer.Spec.ParametersRef
	}
	if ref == nil {
		return nil
	}
	return []string{parametersKey(ref, obj.GetNamespace()).String()}
}

// getParameters reads the object behind a parameters reference. It returns
// found=false when the reference names another kind than the driver accepts,
// or when the object is missing or terminating. A nil reference is valid and
// yields a nil object.
func getParameters(ctx context.Context, reader client.Reader, driver Driver, referrerNamespace string,
	ref *api.AddOnParametersReference) (parameters *unstructured.Unstructured, found bool, err error) {
	if ref == nil {
		return nil, true, nil
	}
	kind := driver.ParametersKind()
	if ref.Group != kind.Group || ref.Kind != kind.Kind {
		return nil, false, nil
	}
	parameters = &unstructured.Unstructured{}
	parameters.SetGroupVersionKind(kind)
	if err := reader.Get(ctx, parametersKey(ref, referrerNamespace), parameters); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !parameters.GetDeletionTimestamp().IsZero() {
		return nil, false, nil
	}
	return parameters, true, nil
}

// acceptClass decides whether this manager accepts an AddOnClass and returns
// its shared parameters.
func acceptClass(ctx context.Context, reader client.Reader, driver Driver, class *api.AddOnClass) (
	*unstructured.Unstructured, conditionState, error) {
	if !class.DeletionTimestamp.IsZero() {
		return nil, conditionState{metav1.ConditionFalse, reasonDeleting, "AddOnClass is terminating"}, nil
	}
	rejected := conditionState{metav1.ConditionFalse, reasonInvalidParameters,
		"Missing, unsupported or invalid AddOnClass parameters"}
	shared, found, err := getParameters(ctx, reader, driver, class.Namespace, class.Spec.ParametersRef)
	if err != nil {
		return nil, conditionState{}, err
	}
	if !found {
		return nil, rejected, nil
	}
	if err := driver.ValidateClass(shared); err != nil {
		ctrl.LoggerFrom(ctx).Info("AddOnClass parameters are invalid", "reason", err.Error())
		return nil, rejected, nil
	}
	return shared, conditionState{metav1.ConditionTrue, reasonAccepted, "AddOnClass accepted"}, nil
}

// addOnsReferencing lists the AddOns whose indexed reference equals key.
func addOnsReferencing(ctx context.Context, reader client.Reader, index string,
	key client.ObjectKey) []reconcile.Request {
	var addons api.AddOnList
	if err := reader.List(ctx, &addons, client.MatchingFields{index: key.String()}); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Unable to list the AddOns that reference an object", "index", index, "object", key)
		return nil
	}
	requests := make([]reconcile.Request, 0, len(addons.Items))
	for i := range addons.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&addons.Items[i])})
	}
	return requests
}

// classesReferencing lists the AddOnClasses whose parameters reference equals key.
func classesReferencing(ctx context.Context, reader client.Reader, key client.ObjectKey) []client.ObjectKey {
	var classes api.AddOnClassList
	if err := reader.List(ctx, &classes, client.MatchingFields{parametersIndex: key.String()}); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Unable to list the AddOnClasses that reference parameters", "object", key)
		return nil
	}
	keys := make([]client.ObjectKey, 0, len(classes.Items))
	for i := range classes.Items {
		keys = append(keys, client.ObjectKeyFromObject(&classes.Items[i]))
	}
	return keys
}

// enqueueAddOnsReferencing maps an object to the AddOns that refer to it
// through the given index.
func enqueueAddOnsReferencing(reader client.Reader, index string) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		return addOnsReferencing(ctx, reader, index, client.ObjectKeyFromObject(obj))
	})
}

// enqueueAddOnsForParameters maps a parameters object to the AddOns that use
// it, either directly or through their AddOnClass. A class can stay accepted
// across a change of its shared parameters, so its status does not announce
// the change to the AddOns.
func enqueueAddOnsForParameters(reader client.Reader) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		key := client.ObjectKeyFromObject(obj)
		requests := addOnsReferencing(ctx, reader, parametersIndex, key)
		for _, class := range classesReferencing(ctx, reader, key) {
			requests = append(requests, addOnsReferencing(ctx, reader, classIndex, class)...)
		}
		return requests
	})
}

// enqueueClassesForParameters maps a parameters object to the AddOnClasses
// that share it.
func enqueueClassesForParameters(reader client.Reader) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		classes := classesReferencing(ctx, reader, client.ObjectKeyFromObject(obj))
		requests := make([]reconcile.Request, 0, len(classes))
		for _, class := range classes {
			requests = append(requests, reconcile.Request{NamespacedName: class})
		}
		return requests
	})
}

// enqueueClassOfAddOn maps an AddOn to the AddOnClass that it selects.
func enqueueClassOfAddOn() handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		addon, ok := obj.(*api.AddOn)
		if !ok {
			return nil
		}
		return []reconcile.Request{{NamespacedName: classref.Key(addon)}}
	})
}
