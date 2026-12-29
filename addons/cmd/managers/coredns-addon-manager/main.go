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

// The coredns-addon-manager command installs CoreDNS on the clusters selected
// by ClusterProfile AddOns.
package main

import (
	"errors"
	"flag"

	"sigs.k8s.io/cluster-inventory-api/addons/cmd/managers/coredns-addon-manager/internal/coredns"
	"sigs.k8s.io/cluster-inventory-api/addons/internal/managerapp"
	"sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
)

func main() {
	var probeImage string
	flag.StringVar(&probeImage, "probe-image", "",
		"Image of this manager. Targets pull it for the DNS readiness probe that runs beside CoreDNS.")

	managerapp.Run("coredns.dns.multicluster.x-k8s.io", func() (addonmanager.Driver, error) {
		if probeImage == "" {
			return nil, errors.New("--probe-image is required")
		}
		return &coredns.Driver{ProbeImage: probeImage}, nil
	})
}
