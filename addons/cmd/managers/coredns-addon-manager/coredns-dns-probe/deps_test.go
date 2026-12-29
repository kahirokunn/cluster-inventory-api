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

package main

import (
	"os/exec"
	"strings"
	"testing"
)

// The probe runs on target clusters beside CoreDNS, so its binary must stay
// small. It may import the standard library only.
func TestDependsOnStandardLibraryOnly(t *testing.T) {
	// DepOnly leaves the probe itself out of the list of its dependencies.
	deps, err := exec.Command("go", "list", "-deps", "-f",
		"{{if and .DepOnly (not .Standard)}}{{.ImportPath}}{{end}}", ".").Output()
	if err != nil {
		t.Fatalf("list the dependencies of the probe: %v", err)
	}
	for _, dep := range strings.Fields(string(deps)) {
		t.Errorf("the probe imports %s, which is outside the standard library", dep)
	}
}
