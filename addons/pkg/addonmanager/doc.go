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

// Package addonmanager implements the common ClusterProfile AddOn protocol.
//
// An AddOn manager serves the AddOnClasses whose spec.manager.name selects
// it. For each AddOn of such a class it resolves the references, connects to
// the cluster selected by the ClusterProfile and asks a Driver to observe,
// apply or remove the installation. The package owns the finalizers and the
// standard conditions. A Driver supplies only the work that is specific to
// one kind of installation.
//
// The controllers run on the inventory cluster. Connections to the target
// clusters come from a multicluster-runtime manager. Register one Driver per
// manager with SetupWithManager.
package addonmanager
