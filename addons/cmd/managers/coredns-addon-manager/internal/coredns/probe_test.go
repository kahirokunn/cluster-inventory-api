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

package coredns

import (
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	install "sigs.k8s.io/cluster-inventory-api/addons/internal/installation"
)

// The Deployment runs the readiness probe from the image of this manager. The
// image holds every program of the manager directory under /bin, named after
// its directory. The command in the manifest must therefore name a program
// directory beside the manager.
func TestProbeCommandNamesAProgramOfTheManagerImage(t *testing.T) {
	bundle, err := install.Read(strings.NewReader(manifests))
	if err != nil {
		t.Fatal(err)
	}
	probe, err := install.Container(bundle.Find("Deployment"), probeContainer)
	if err != nil {
		t.Fatal(err)
	}
	command, _ := probe["command"].([]any)
	if len(command) != 1 {
		t.Fatalf("expected the probe command to be one program path, got %v", probe["command"])
	}
	program, _ := command[0].(string)
	if path.Dir(program) != "/bin" {
		t.Fatalf("the image holds its programs in /bin, the probe command is %q", program)
	}
	if _, err := os.Stat(filepath.Join("..", "..", path.Base(program), "main.go")); err != nil {
		t.Fatalf("no program named %s beside the manager: %v", path.Base(program), err)
	}
}
