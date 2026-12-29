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
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadTakesTheVersionsFromTheShippedManifests(t *testing.T) {
	dir := t.TempDir()
	release := []byte(`
apiVersion: v1
kind: Namespace
metadata: {name: cert-manager}
---
apiVersion: v1
kind: ServiceAccount
metadata: {name: cert-manager, namespace: cert-manager}
`)
	for _, name := range []string{
		"cert-manager-v1.0.0.yaml", "cert-manager-addon-manager", "cert-manager-notes.yaml", "other-v1.0.0.yaml",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), release, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Load(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal("loaded without the manifest of the default version", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cert-manager-"+currentVersion+".yaml"), release, 0o600); err != nil {
		t.Fatal(err)
	}
	driver, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(driver.versions) != 2 || driver.versions["v1.0.0"] == nil || driver.versions[currentVersion] == nil {
		t.Fatal("expected exactly the two shipped releases", len(driver.versions))
	}
	if driver.versions[currentVersion].Find("Namespace") != nil {
		t.Fatal("kept the shared Namespace in the installation")
	}
	if driver.versions[currentVersion].Find("ServiceAccount") == nil {
		t.Fatal("lost an object of the release")
	}
}
