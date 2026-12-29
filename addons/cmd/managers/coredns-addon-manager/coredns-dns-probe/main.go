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

// The coredns-dns-probe command serves the readiness probe that runs beside
// CoreDNS on a target cluster. It ships in the image of the CoreDNS manager
// and depends only on the standard library, so that the binary stays small.
package main

import (
	"flag"
	"fmt"
	"os"
)

func main() {
	domain := flag.String("domain", "cluster.local",
		"Cluster domain under which the local CoreDNS must resolve kubernetes.default.svc.")
	flag.Parse()

	if err := serve(*domain); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
