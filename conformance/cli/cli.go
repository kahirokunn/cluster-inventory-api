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

// Package cli registers the standard conformance flags for a Go test binary.
// Tests that define their own flags can import conformance directly instead.
package cli

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/cluster-inventory-api/conformance"
)

var options conformance.Options

func init() {
	registerFlags(flag.CommandLine, &options)
}

func registerFlags(fs *flag.FlagSet, o *conformance.Options) {
	// An omitted value gets the suite default. An explicit blank must
	// never select a default cluster, report destination or submission value.
	nonBlank := func(target *string) func(string) error {
		return func(value string) error {
			if strings.TrimSpace(value) == "" {
				return errors.New("expected a non-blank value")
			}
			*target = value
			return nil
		}
	}
	fs.Func("kubeconfig", "kubeconfig `path` for the inventory cluster", nonBlank(&o.Kubeconfig))
	fs.Func("context", "kubeconfig context `name`", nonBlank(&o.Context))
	fs.StringVar(&o.Namespace, "namespace", "", "inventory namespace")
	fs.StringVar(&o.ClusterManager, "cluster-manager", "", "spec.clusterManager.name (empty observes all managers)")
	fs.IntVar(&o.ExpectedClusters, "expected-clusters", 0, "expected managed profiles; zero requires at least one")
	fs.StringVar(&o.DecisionNamespace, "decision-namespace", "", "namespace containing PlacementDecisions")
	fs.StringVar(&o.SchedulerName, "scheduler-name", "", "select decision revisions by schedulerName; empty selects all")
	fs.Func("apis", "comma-separated APIs: "+conformance.ClusterProfileAPI+" (default), "+
		conformance.PlacementDecisionAPI, list(&o.APIs, true))
	fs.Func("profiles", "comma-separated profiles: "+conformance.ProducerProfile+", "+
		conformance.PlacementDecisionProducerProfile, list(&o.Profiles, true))
	fs.Func("supported-features", "comma-separated optional capabilities", list(&o.SupportedFeatures, false))
	fs.StringVar(&o.TestFilter, "test-filter", "", "development-only label expression")
	fs.Func("run-mode", "development (default) or submission", nonBlank(&o.RunMode))

	impl := &o.Implementation
	fs.StringVar(&impl.Organization, "organization", "", "implementation organization")
	fs.StringVar(&impl.Project, "project", "", "implementation project")
	fs.StringVar(&impl.Version, "version", "", "implementation version")
	fs.StringVar(&impl.Revision, "revision", "", "implementation source commit")
	fs.BoolVar(&impl.Dirty, "dirty", false, "implementation source contains uncommitted changes")
	fs.Func("mode", "implementation operating `mode` (default \"default\")", nonBlank(&impl.Mode))
	fs.StringVar(&impl.URL, "url", "", "implementation URL")
	fs.Func("contact", "comma-separated maintainer contacts", list(&impl.Contact, false))
	fs.StringVar(&impl.Reproduction, "reproduction", "", "pinned test source or reproduction artifact URL")
	fs.Func("suite-version", "suite version or snapshot (default development)", nonBlank(&o.Suite.Version))
	fs.StringVar(&o.Suite.Revision, "suite-revision", "", "suite source commit; explicit for local replacements")
	fs.BoolVar(&o.Suite.Dirty, "suite-dirty", false, "suite source contains uncommitted changes")

	fs.Func("report-dir", "report output directory (default current directory)", nonBlank(&o.ReportDirectory))
	fs.Func("report-format", "comma-separated formats: html (default), yaml", list(&o.ReportFormats, true))
	fs.Func("report-output", "single (default) or per-api", func(value string) error {
		if value != "single" && value != "per-api" {
			return fmt.Errorf("unknown report-output %q", value)
		}
		o.ReportPerAPI = value == "per-api"
		return nil
	})
	fs.Func("timeout", "positive `duration` shared by all API observations (default 30s)", func(value string) error {
		d, err := time.ParseDuration(value)
		if err != nil {
			return err
		}
		if d <= 0 {
			return errors.New("timeout must be positive")
		}
		o.Timeout = d
		return nil
	})

	// Older test commands may still pass these flags without importing Ginkgo.
	if fs.Lookup("ginkgo.label-filter") == nil {
		fs.String("ginkgo.label-filter", "", "combined with test-filter using AND")
	}
	if fs.Lookup("ginkgo.v") == nil {
		fs.Bool("ginkgo.v", false, "use go test -v for verbosity")
	}
}

func list(target *[]string, required bool) func(string) error {
	return func(value string) error {
		var items []string
		for item := range strings.SplitSeq(value, ",") {
			if item = strings.TrimSpace(item); item != "" {
				items = append(items, item)
			}
		}
		if required && len(items) == 0 {
			return errors.New("expected at least one value")
		}
		*target = items
		return nil
	}
}

// RunConformance runs the selected profiles with the flags parsed by go test.
func RunConformance(t *testing.T) {
	t.Helper()
	if err := validateArguments(flag.CommandLine, os.Args[1:]); err != nil {
		t.Fatalf("%v (no reports written)", err)
	}
	conformance.RunConformance(t, runnerOptions(flag.CommandLine, options))
}

func runnerOptions(fs *flag.FlagSet, o conformance.Options) conformance.Options {
	if f := fs.Lookup("ginkgo.label-filter"); f != nil && f.Value.String() != "" {
		legacy := f.Value.String()
		if o.TestFilter == "" {
			o.TestFilter = legacy
		} else {
			o.TestFilter = fmt.Sprintf("(%s) && (%s)", o.TestFilter, legacy)
		}
	}
	return o
}

// Go consumes the next argument as a value even if it is another flag.
// Only the original arguments distinguish --mode --help from --mode=--help.
func validateArguments(fs *flag.FlagSet, args []string) error {
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected positional argument %q: pass lists as one argument and use = for booleans", fs.Arg(0))
	}
	for len(args) > 1 {
		arg := args[0]
		args = args[1:]
		if !strings.HasPrefix(arg, "-") || strings.Contains(arg, "=") {
			continue
		}
		f := fs.Lookup(strings.TrimLeft(arg, "-"))
		if f == nil {
			continue
		}
		if b, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && b.IsBoolFlag() {
			continue
		}
		value := args[0]
		args = args[1:]
		if strings.HasPrefix(value, "-") {
			name, _, _ := strings.Cut(value[1:], "=")
			if strings.HasPrefix(name, "-") || name == "h" || name == "help" || fs.Lookup(name) != nil {
				return fmt.Errorf("missing value for --%s, use --%s=value for a literal flag", f.Name, f.Name)
			}
		}
	}
	return nil
}
