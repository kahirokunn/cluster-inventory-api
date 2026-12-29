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

// The cert-manager-addon-manager command installs cert-manager on the clusters
// selected by ClusterProfile AddOns.
package main

import (
	"flag"
	"os"
	"path/filepath"

	"sigs.k8s.io/cluster-inventory-api/addons/cmd/managers/cert-manager-addon-manager/internal/certmanager"
	"sigs.k8s.io/cluster-inventory-api/addons/internal/managerapp"
	"sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
)

func main() {
	var manifestsDir string
	flag.StringVar(&manifestsDir, "manifests-dir", "",
		"Directory with the verified cert-manager release manifests. Defaults to the directory of this binary.")

	managerapp.Run("cert-manager.certificates.multicluster.x-k8s.io", func() (addonmanager.Driver, error) {
		if manifestsDir == "" {
			executable, err := os.Executable()
			if err != nil {
				return nil, err
			}
			manifestsDir = filepath.Dir(executable)
		}
		return certmanager.Load(manifestsDir)
	})
}
