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

package conformance

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Go and pflag consume the next argument even when it is another flag.
// Help and the end-of-options marker need not be registered. Treat unknown
// long flags as ambiguous too, including flags defined only on a pflag set.
func looksLikeFlag(fs *flag.FlagSet, value string) bool {
	if fs == nil || !strings.HasPrefix(value, "-") {
		return false
	}
	name, _, _ := strings.Cut(value[1:], "=")
	return strings.HasPrefix(name, "-") || name == "h" || name == "help" || fs.Lookup(name) != nil
}

var errFlagAsValue = errors.New("expected a value, got another flag")

type csvFlag struct {
	standalone   *flag.FlagSet
	target       *[]string
	requireValue bool
}

func (csvFlag) Type() string { return "csv" }

func (v csvFlag) String() string {
	if v.target == nil {
		return ""
	}
	return strings.Join(*v.target, ",")
}

func (v csvFlag) Set(s string) error {
	if looksLikeFlag(v.standalone, s) {
		return errFlagAsValue
	}
	out := []string{}
	for _, item := range strings.Split(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	if v.requireValue && len(out) == 0 {
		return errors.New("expected at least one value")
	}
	*v.target = out
	return nil
}

// Preserve typed lookups for flag.Getter and pflag.
type stringFlag struct {
	standalone *flag.FlagSet
	target     *string
	state      *sharedFlagState
	nonBlank   bool
}

func (v *stringFlag) String() string {
	if v.target == nil {
		return ""
	}
	return *v.target
}

func (*stringFlag) Type() string { return "string" }
func (v *stringFlag) Get() any   { return v.String() }

func (v *stringFlag) validate(s string) error {
	if looksLikeFlag(v.standalone, s) {
		return errFlagAsValue
	}
	if v.nonBlank && strings.TrimSpace(s) == "" {
		return errors.New("expected a non-blank value")
	}
	return nil
}

func (v *stringFlag) Set(s string) error {
	if err := v.validate(s); err != nil {
		return err
	}
	v.assign(s)
	return nil
}

func (v *stringFlag) assign(value string) {
	*v.target = value
	if v.state != nil {
		*v.state = sharedFlagState{explicitEmpty: value == ""}
	}
}

// A flag may hide its value in help text but expose it through Get.
// A string getter (including a named string type) can report an explicit
// empty selection. A blank display string alone is ambiguous.
func readStringFlag(v flag.Value) (string, bool) {
	shared, _ := v.(*sharedStringFlag)
	if shared != nil {
		v = shared.owner
	}
	if getter, ok := v.(flag.Getter); ok {
		// flag.TextVar returns a pointer to the parsed value. Read the
		// string itself even if the owner hides it when formatting text.
		value := reflect.Indirect(reflect.ValueOf(getter.Get()))
		if value.Kind() == reflect.String {
			return value.String(), true
		}
	}
	// A struct-backed TextVar exposes its selection through String.
	// An explicit empty argument disambiguates a blank display value.
	if shared != nil && shared.argument != nil &&
		(*shared.argument == "" || reflect.TypeOf(v).Kind() == reflect.Func) {
		return shared.String(), true
	}
	value := v.String()
	return value, value != ""
}

// Keep an existing string flag bound to its owner and capture the parsed
// value for the suite, even for callbacks that cannot return it.
type sharedStringFlag struct {
	stringFlag
	owner    flag.Value
	argument *string
}

func (v *sharedStringFlag) String() string {
	// Keep the flag owner's default visible even when the suite has
	// a different default. flag.Func cannot report its parsed value.
	if v.owner != nil {
		if parsed := v.owner.String(); parsed != "" {
			return parsed
		}
	}
	if v.argument != nil && reflect.TypeOf(v.owner).Kind() == reflect.Func {
		return *v.argument
	}
	return ""
}

func (v *sharedStringFlag) Type() string {
	if owner, ok := v.owner.(interface{ Type() string }); ok {
		return owner.Type()
	}
	return "string"
}

func (v *sharedStringFlag) Get() any {
	if owner, ok := v.owner.(flag.Getter); ok {
		return owner.Get()
	}
	return v.String()
}

func (v *sharedStringFlag) Set(s string) error {
	if err := v.validate(s); err != nil {
		return err
	}
	// An owner may trim its input. Do not let whitespace turn into an
	// explicit empty selector, which would select every scheduler.
	if s != "" && strings.TrimSpace(s) == "" {
		return errors.New("flag value cannot contain only whitespace")
	}
	if err := v.owner.Set(s); err != nil {
		return err
	}
	v.argument = &s
	if v.target != nil {
		value, ok := readStringFlag(v)
		if !ok || v.nonBlank && strings.TrimSpace(value) == "" {
			return errors.New("cannot read parsed flag value")
		}
		v.assign(value)
	}
	return nil
}

// Wrap the owner's flag.Value to capture arguments while forwarding Set,
// flag.Getter and pflag Type. The concrete value type changes.
func (s *sharedFlagState) bind(fs *flag.FlagSet, name, usage string, target *string) {
	// Explicit arguments take precedence over Options, then the current
	// owner's default. Read that default before changing the target:
	// the owner's StringVar may point to the same field.
	keepEmpty := *target == "" && s.explicitEmpty
	hasOption := keepEmpty || *target != "" && *target != s.inherited
	*s = sharedFlagState{explicitEmpty: keepEmpty}
	binding := stringFlag{target: target, nonBlank: name == kubeconfigFlag, state: s}
	f := fs.Lookup(name)
	if f == nil {
		if !hasOption {
			*target = ""
		}
		fs.Var(&binding, name, usage)
		return
	}
	value, readable := readStringFlag(f.Value)
	// pflag calls Value.Set without recording a Go flag visit. After
	// parsing we cannot distinguish omission from an explicit default.
	// Do not guess if that would choose a different path or selector.
	visited := false
	fs.Visit(func(other *flag.Flag) { visited = visited || other == f })
	if fs.Parsed() && !visited && f.Value.String() == f.DefValue && hasOption && *target != value {
		value, readable = "", false
	}
	// AddGoFlag can set one value without parsing or visiting the Go set.
	if visited || fs.Parsed() || f.Value.String() != f.DefValue {
		*target = value
		s.invalid = !readable || binding.nonBlank && strings.TrimSpace(value) == ""
		s.explicitEmpty = !s.invalid && value == ""
	} else if !hasOption {
		*target = value
		s.inherited = value
	}
	f.Value = &sharedStringFlag{stringFlag: binding, owner: f.Value}
}

type timeoutFlag time.Duration

func (v *timeoutFlag) String() string { return time.Duration(*v).String() }
func (*timeoutFlag) Type() string     { return "duration" }
func (v *timeoutFlag) Get() any       { return time.Duration(*v) }
func (v *timeoutFlag) Set(s string) error {
	d, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	if d <= 0 {
		return errors.New("timeout must be positive")
	}
	*v = timeoutFlag(d)
	return nil
}

// RegisterFlags binds both producer profiles to a standalone command's
// FlagSet. Call it after defining caller-owned flags and before parsing.
// Late registration rejects ambiguous shared values even when omitted.
// Parsing rejects flag-like values even with "=" because flag.Value.Set
// receives only the value. Set such literals directly on Options.
func RegisterFlags(fs *flag.FlagSet, o *Options) {
	registerSharedFlags(fs, o)
	o.decisionNamespaceFlag.bind(fs, decisionNamespaceFlag, decisionNamespaceUsage, &o.DecisionNamespace)
	o.schedulerNameFlag.bind(fs, schedulerNameFlag, schedulerNameUsage, &o.SchedulerName)
	// TestConformance can distinguish inline values using the original
	// arguments. A standalone parser may not even be reading os.Args.
	fs.VisitAll(func(f *flag.Flag) {
		switch v := f.Value.(type) {
		case *stringFlag:
			v.standalone = fs
		case *sharedStringFlag:
			v.standalone = fs
		case *csvFlag:
			v.standalone = fs
		}
	})
}

func registerSharedFlags(fs *flag.FlagSet, o *Options) {
	*o = defaults(*o)
	o.kubeconfigFlag.bind(fs, kubeconfigFlag, "kubeconfig `path` for the inventory cluster", &o.Kubeconfig)
	fs.Var(&stringFlag{target: &o.Context, nonBlank: true}, "context", "kubeconfig context `name`")
	fs.Var(&stringFlag{target: &o.Namespace}, "namespace", "inventory namespace")
	fs.Var(&stringFlag{target: &o.ClusterManager}, "cluster-manager",
		"spec.clusterManager.name under test; empty observes all managers")
	fs.IntVar(
		&o.ExpectedClusters,
		"expected-clusters",
		o.ExpectedClusters,
		"expected number of managed profiles; zero requires at least one",
	)
	apis, names := make([]string, 0, len(registry)), make([]string, 0, len(registry))
	for _, p := range registry {
		apis, names = append(apis, p.api), append(names, p.name)
	}
	fs.Var(&csvFlag{target: &o.APIs, requireValue: true}, "apis",
		"APIs to observe ("+strings.Join(apis, ", ")+"); default "+apis[0])
	fs.Var(&csvFlag{target: &o.Profiles, requireValue: true}, "profiles",
		"conformance profiles ("+strings.Join(names, ", ")+"); default "+names[0])
	fs.Var(&csvFlag{target: &o.SupportedFeatures}, "supported-features",
		"optional capabilities claimed by this implementation")
	fs.Var(&stringFlag{target: &o.TestFilter}, "test-filter", "development-only label expression")
	fs.Var(&stringFlag{target: &o.RunMode, nonBlank: true}, "run-mode", "run `mode` (development or submission)")
	fs.Var(&stringFlag{target: &o.Implementation.Organization}, "organization", "implementation organization")
	fs.Var(&stringFlag{target: &o.Implementation.Project}, "project", "implementation project")
	fs.Var(&stringFlag{target: &o.Implementation.Version}, "version", "implementation version")
	fs.Var(&stringFlag{target: &o.Implementation.Revision}, "revision", "implementation source commit")
	fs.BoolVar(
		&o.Implementation.Dirty,
		"dirty",
		o.Implementation.Dirty,
		"implementation source contains uncommitted changes",
	)
	fs.Var(&stringFlag{target: &o.Implementation.Mode, nonBlank: true}, "mode", "implementation operating `mode`")
	fs.Var(&stringFlag{target: &o.Implementation.URL}, "url", "implementation URL")
	fs.Var(&csvFlag{target: &o.Implementation.Contact}, "contact", "maintainer contacts")
	fs.Var(&stringFlag{target: &o.Implementation.Reproduction}, "reproduction",
		"pinned test source or reproduction artifact URL")
	fs.Var(&stringFlag{target: &o.Suite.Version, nonBlank: true}, "suite-version",
		"suite module `version` or source snapshot")
	fs.Var(&stringFlag{target: &o.Suite.Revision}, "suite-revision",
		"suite source commit; explicit for local replacements")
	fs.BoolVar(&o.Suite.Dirty, "suite-dirty", o.Suite.Dirty, "suite source contains uncommitted changes")
	fs.Var(&stringFlag{target: &o.ReportDirectory, nonBlank: true}, "report-dir", "report output `directory`")
	fs.Var(&csvFlag{target: &o.ReportFormats, requireValue: true}, "report-format", "html,yaml")
	fs.Func("report-output", "single or per-api", func(v string) error {
		switch v {
		case "single":
			o.ReportPerAPI = false
		case "per-api":
			o.ReportPerAPI = true
		default:
			return fmt.Errorf("unknown report-output %q", v)
		}
		return nil
	})
	fs.Var((*timeoutFlag)(&o.Timeout), "timeout", "positive `duration` shared by all selected API observations")
}

// Importing the suite registers shared and ClusterProfile flags. Downstream
// test binaries opt into scheduler flags with RegisterPlacementDecisionFlags.
var cliOptions Options

func init() {
	registerSharedFlags(flag.CommandLine, &cliOptions)
	registerLegacyFlags(flag.CommandLine)
}

// RegisterPlacementDecisionFlags adds --decision-namespace and --scheduler-name
// to flag.CommandLine for TestConformance. Call it after defining any flags
// owned by the test binary and before flag.Set, pflag.AddGoFlagSet or parsing.
// Otherwise pflag can keep an earlier callback that bypasses the suite.
func RegisterPlacementDecisionFlags() {
	registerPlacementDecisionFlags(flag.CommandLine)
}

const (
	kubeconfigFlag         = "kubeconfig"
	schedulerNameFlag      = "scheduler-name"
	decisionNamespaceFlag  = "decision-namespace"
	decisionNamespaceUsage = "namespace a scheduler publishes PlacementDecisions to"
	schedulerNameUsage     = "select decision revisions containing a slice with this schedulerName (empty selects all)"
)

func registerPlacementDecisionFlags(fs *flag.FlagSet) {
	if fs.Parsed() {
		// Wrapping an already parsed callback would hide the missing value.
		return
	}
	register := func(name, usage string) {
		f := fs.Lookup(name)
		if f == nil {
			fs.String(name, "", usage)
			return
		}
		if _, registered := f.Value.(*sharedStringFlag); registered {
			return
		}
		f.Value = &sharedStringFlag{owner: f.Value}
	}
	register(decisionNamespaceFlag, decisionNamespaceUsage)
	register(schedulerNameFlag, schedulerNameUsage)
}

func registerLegacyFlags(fs *flag.FlagSet) {
	if fs.Lookup("ginkgo.label-filter") == nil {
		fs.String("ginkgo.label-filter", "", "alias for test-filter; combined with test-filter using AND")
	}
	if fs.Lookup("ginkgo.v") == nil {
		fs.Bool("ginkgo.v", false, "compatibility flag; Go test -v controls verbosity")
	}
}

func commandLineOptions(fs *flag.FlagSet, o Options) Options {
	readSharedFlag := func(name string, target *string, unreadable *bool) {
		f := fs.Lookup(name)
		if f == nil {
			return
		}
		value, readable := readStringFlag(f.Value)
		// An omitted callback may be unreadable. TestMain may also clear
		// an unused kubeconfig default. Neither can clear an explicit path.
		shared, _ := f.Value.(*sharedStringFlag)
		if shared != nil && shared.argument == nil && value == "" {
			readable = true
			fs.Visit(func(set *flag.Flag) {
				if set == f {
					readable = false
				}
			})
		}
		if name == kubeconfigFlag && strings.TrimSpace(value) == "" {
			if value != "" || *unreadable || shared != nil && shared.argument != nil {
				readable = false
			}
		}
		*target = value
		*unreadable = !readable
	}
	readSharedFlag(kubeconfigFlag, &o.Kubeconfig, &o.kubeconfigFlag.invalid)
	readSharedFlag(decisionNamespaceFlag, &o.DecisionNamespace, &o.decisionNamespaceFlag.invalid)
	readSharedFlag(schedulerNameFlag, &o.SchedulerName, &o.schedulerNameFlag.invalid)
	if f := fs.Lookup("ginkgo.label-filter"); f != nil && f.Value.String() != "" {
		if o.TestFilter == "" {
			o.TestFilter = f.Value.String()
		} else {
			o.TestFilter = fmt.Sprintf("(%s) && (%s)", o.TestFilter, f.Value.String())
		}
	}
	return o
}

// TestConformance runs the suite with Go test flags. Use RunConformance
// with explicit options when the caller owns argument parsing.
func TestConformance(t *testing.T) {
	t.Helper()
	if err := validateTestArguments(flag.CommandLine, os.Args[1:]); err != nil {
		t.Fatal(err)
	}
	RunConformance(t, commandLineOptions(flag.CommandLine, cliOptions))
}

func validateTestArguments(fs *flag.FlagSet, args []string) error {
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments, pass each flag value as one argument (no reports written)")
	}
	// Go accepts another flag as a value. A missing argument before
	// --kubeconfig or --context would silently select the default cluster.
	for len(args) > 1 {
		arg := args[0]
		args = args[1:]
		if !strings.HasPrefix(arg, "-") {
			continue // A value for a flag registered only with pflag.
		}
		f := fs.Lookup(strings.TrimLeft(arg, "-"))
		if f == nil { // Inline value, e.g. --mode=--context=local.
			continue
		}
		if b, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && b.IsBoolFlag() {
			continue
		}
		value := args[0]
		args = args[1:]
		if looksLikeFlag(fs, value) {
			return fmt.Errorf("missing value for --%s, use --%s=value for a literal flag (no reports written)", f.Name, f.Name)
		}
	}
	return nil
}
