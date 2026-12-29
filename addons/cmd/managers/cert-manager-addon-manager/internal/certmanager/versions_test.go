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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// The image ships the releases that assets.mk downloads, and the chart lets a
// class select the versions in the enum of its parameters CRD. Both lists
// must name the same versions and include the default one.
func TestShippedVersionsMatchTheSelectableVersions(t *testing.T) {
	assets, err := os.ReadFile(filepath.Join("..", "..", "assets.mk"))
	if err != nil {
		t.Fatal(err)
	}
	var shipped []string
	for _, line := range strings.Split(string(assets), "\n") {
		if versions, ok := strings.CutPrefix(line, "CERT_MANAGER_VERSIONS :="); ok {
			shipped = strings.Fields(versions)
		}
	}

	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "..", "..",
		"charts", "cert-manager-addon-manager", "crds", "certmanagerparameters.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var crd map[string]any
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatal(err)
	}
	versions, _, err := unstructured.NestedSlice(crd, "spec", "versions")
	if err != nil || len(versions) != 1 {
		t.Fatalf("expected one version in the parameters CRD: %v", err)
	}
	selectable, _, err := unstructured.NestedStringSlice(versions[0].(map[string]any),
		"schema", "openAPIV3Schema", "properties", "spec", "properties", "version", "enum")
	if err != nil {
		t.Fatal(err)
	}

	slices.Sort(shipped)
	slices.Sort(selectable)
	if len(shipped) == 0 || !slices.Equal(shipped, selectable) {
		t.Fatalf("assets.mk ships %v, the chart lets a class select %v", shipped, selectable)
	}
	if !slices.Contains(shipped, currentVersion) {
		t.Fatalf("the default version %s is not among the shipped versions %v", currentVersion, shipped)
	}
}
