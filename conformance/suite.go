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
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	ginkgotypes "github.com/onsi/ginkgo/v2/types"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	cp "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
	cpclient "sigs.k8s.io/cluster-inventory-api/client/clientset/versioned"
)

const excludedByFilter = "Excluded by test filter"

func defaults(o Options) Options {
	if o.RunMode == "" {
		o.RunMode = Development
	}
	if o.Timeout == 0 {
		o.Timeout = 30 * time.Second
	}
	if o.Implementation.Mode == "" {
		o.Implementation.Mode = "default"
	}
	if o.Suite.Version == "" {
		o.Suite.Version = "development"
	}
	if len(o.ReportFormats) == 0 {
		o.ReportFormats = []string{ReportFormatHTML}
	}
	if o.ReportDirectory == "" {
		o.ReportDirectory = "."
	}
	return o
}

func validateNamespaceName(name string) error {
	if problems := validation.IsDNS1123Label(name); len(problems) > 0 {
		return fmt.Errorf("invalid namespace %q: %s", name, strings.Join(problems, ", "))
	}
	return nil
}

func validateInventory(namespace string, expectedClusters int) error {
	if strings.TrimSpace(namespace) == "" {
		return errors.New("namespace is required: select an inventory managed by the implementation")
	}
	if expectedClusters < 0 {
		return errors.New("expected-clusters must not be negative")
	}
	return validateNamespaceName(namespace)
}

func validateRunMode(mode string) error {
	if mode != Development && mode != Submission {
		return fmt.Errorf("unknown run-mode %q", mode)
	}
	return nil
}

// selectProfiles resolves --apis and --profiles. With neither set only the
// default profile runs, so existing invocations keep their meaning.
func selectProfiles(o Options) ([]profile, error) {
	for _, api := range o.APIs {
		if !slices.ContainsFunc(registry, func(p profile) bool { return p.api == api }) {
			return nil, fmt.Errorf("unknown API %q", api)
		}
	}
	for _, name := range o.Profiles {
		if _, ok := lookupProfile(name); !ok {
			return nil, fmt.Errorf("unknown profile %q", name)
		}
	}
	if len(o.APIs) == 0 && len(o.Profiles) == 0 {
		return registry[:1], nil
	}
	selected := slices.DeleteFunc(slices.Clone(registry), func(p profile) bool {
		return len(o.APIs) > 0 && !slices.Contains(o.APIs, p.api) ||
			len(o.Profiles) > 0 && !slices.Contains(o.Profiles, p.name)
	})
	if len(selected) == 0 {
		return nil, errors.New("the selected APIs and profiles do not match any profile")
	}
	return selected, nil
}

func validateOptions(o Options, selected []profile) error {
	allowed := make([]string, 0, len(selected))
	for _, p := range selected {
		allowed = append(allowed, p.features...)
	}
	if o.invalidKubeconfigFlag && strings.TrimSpace(o.Kubeconfig) == "" {
		return errors.New("empty, ambiguous or unreadable --kubeconfig: register flags before parsing")
	}
	if o.Timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	if err := validateRunMode(o.RunMode); err != nil {
		return err
	}
	if err := validateFeatures(o.SupportedFeatures, allowed); err != nil {
		names := make([]string, 0, len(selected))
		for _, p := range selected {
			names = append(names, p.name)
		}
		return fmt.Errorf("selected profiles %s: %w", strings.Join(names, ", "), err)
	}
	if err := validateFormats(o.ReportFormats); err != nil {
		return err
	}
	if o.RunMode == Submission {
		if o.TestFilter != "" {
			return errors.New("submission runs cannot filter checks; select APIs, profiles, and supported features instead")
		}
		return validateMetadata(o.Implementation, o.Suite)
	}
	return nil
}

func validateFeatures(names, allowed []string) error {
	seen := map[string]bool{}
	for _, f := range names {
		if !slices.Contains(allowed, f) {
			return fmt.Errorf("unsupported feature %q", f)
		}
		if seen[f] {
			return fmt.Errorf("duplicate supported feature %q", f)
		}
		seen[f] = true
	}
	if seen[InventoryMemberUniqueness] && !seen[InventoryMemberID] {
		return errors.New("InventoryMemberUniqueness requires InventoryMemberID support")
	}
	return nil
}

func newReport(o Options, p profile) ConformanceReport {
	supported := slices.Clone(o.SupportedFeatures)
	slices.Sort(supported)
	return ConformanceReport{
		APIVersion: ReportAPIVersion, Kind: ReportKind, Date: time.Now().UTC().Format(time.RFC3339Nano), RunMode: o.RunMode,
		Implementation: o.Implementation,
		Suite:          SuiteInfo{Source: o.Suite, CatalogDigest: p.digest()},
		Specification:  p.spec,
		API:            APIInfo{GroupVersion: cp.GroupVersion.String(), Revision: APIRevision},
		Environment:    p.environment(o),
		Profiles: []ProfileReport{
			{
				Name:              p.name,
				API:               p.api,
				Role:              RoleProducer,
				SupportedFeatures: supported,
				Tests:             []TestResult{},
			},
		},
		Result: Undetermined,
	}
}

func connect(o Options) (Options, error) {
	if o.Kubernetes != nil && o.ClusterInventory != nil {
		return o, nil
	}
	cfg := o.Config
	var err error
	if cfg == nil {
		rules := clientcmd.NewDefaultClientConfigLoadingRules()
		rules.ExplicitPath = o.Kubeconfig
		overrides := &clientcmd.ConfigOverrides{ClusterDefaults: clientcmd.ClusterDefaults, CurrentContext: o.Context}
		cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
		if err != nil {
			return o, fmt.Errorf("load kubeconfig: %w", err)
		}
	}
	cfg = rest.CopyConfig(cfg)
	cfg.Timeout = o.Timeout
	if o.Kubernetes == nil {
		o.Kubernetes, err = kubernetes.NewForConfig(cfg)
		if err != nil {
			return o, err
		}
	}
	if o.ClusterInventory == nil {
		o.ClusterInventory, err = cpclient.NewForConfig(cfg)
		if err != nil {
			return o, err
		}
	}
	return o, nil
}

// DiscoveryInterface has no context parameters. For custom implementations,
// stop waiting on cancellation; the buffered result lets the call finish later.
func awaitDiscovery[T any](ctx context.Context, observe func() (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	type result struct {
		value T
		err   error
	}
	done := make(chan result, 1)
	go func() {
		value, err := observe()
		done <- result{value: value, err: err}
	}()
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case r := <-done:
		return r.value, r.err
	}
}

func serverVersion(ctx context.Context, d discovery.DiscoveryInterface) (*version.Info, error) {
	if client, ok := d.(*discovery.DiscoveryClient); ok {
		response := client.RESTClient().Get().AbsPath("/version").Do(ctx)
		body, err := response.Raw()
		if err != nil {
			// Error decodes the server's Status message, which Raw omits.
			return nil, response.Error()
		}
		var info version.Info
		if err := json.Unmarshal(body, &info); err != nil {
			return nil, fmt.Errorf("decode server version: %w", err)
		}
		return &info, nil
	}
	return awaitDiscovery(ctx, d.ServerVersion)
}

func serverResources(ctx context.Context, d discovery.DiscoveryInterface) (*metav1.APIResourceList, error) {
	if client, ok := d.(*discovery.DiscoveryClient); ok {
		resources := &metav1.APIResourceList{GroupVersion: cp.GroupVersion.String()}
		err := client.RESTClient().Get().AbsPath("/apis/" + cp.GroupVersion.String()).Do(ctx).Into(resources)
		return resources, err
	}
	return awaitDiscovery(ctx, func() (*metav1.APIResourceList, error) {
		return d.ServerResourcesForGroupVersion(cp.GroupVersion.String())
	})
}

// Run observes one profile. On invalid selection or shared options it
// returns check diagnostics without a writable profile name or API.
// Use RunAll to select multiple profiles.
// Run never registers clusters, writes resources, modifies Options, or retries.
func Run(ctx context.Context, options Options) (ConformanceReport, error) {
	o := defaults(options)
	selected, err := selectProfiles(o)
	if len(selected) > 1 {
		err = errors.New("more than one profile is selected; use RunAll")
	}
	if err == nil {
		var runs []profileRun
		runs, err = selectChecks(o, selected)
		if err == nil {
			ctx, cancel := context.WithTimeout(ctx, o.Timeout)
			defer cancel()
			p := runs[0]
			if len(p.checks) > 0 {
				err = p.validateEnvironment(p.environment(o))
			}
			return run(ctx, o, p, err)
		}
	}
	// Keep legacy check outcomes without allowing invalid inputs to replace a report.
	diagnostic := diagnosticProfile(o)
	if len(selected) == 1 {
		diagnostic = selected[0]
	}
	diagnostic.name, diagnostic.api = "", ""
	return run(ctx, o, profileRun{profile: diagnostic}, err)
}

// Use the requested catalog if the selectors identify a single known profile,
// even when the other selector is misspelled. Otherwise keep the legacy catalog.
func diagnosticProfile(o Options) profile {
	var matches []profile
	for _, p := range registry {
		if slices.Contains(o.APIs, p.api) || slices.Contains(o.Profiles, p.name) {
			matches = append(matches, p)
		}
	}
	if len(matches) == 1 {
		return matches[0]
	}
	return clusterProfileProducer
}

type profileRun struct {
	profile
	checks map[string]bool
}

func selectChecks(o Options, selected []profile) ([]profileRun, error) {
	if err := validateOptions(o, selected); err != nil {
		return nil, err
	}
	filter, err := ginkgotypes.ParseLabelFilter(o.TestFilter)
	if err != nil {
		return nil, fmt.Errorf("invalid test filter: %w", err)
	}
	runs := make([]profileRun, 0, len(selected))
	for _, p := range selected {
		checks := map[string]bool{}
		for _, req := range p.catalog {
			level := RequiredLabel
			if req.Optional() {
				level = OptionalLabel
			}
			if filter([]string{req.ID, level, p.api, p.name, req.Feature}) {
				checks[req.ID] = true
			}
		}
		if len(checks) > 0 && p.api == PlacementDecisionAPI {
			if o.unreadableSchedulerName && o.SchedulerName == "" {
				return nil, errors.New("cannot read --scheduler-name: register flags before parsing, even if omitted")
			}
			if o.unreadableDecisionNamespace && o.DecisionNamespace == "" {
				return nil, errors.New("cannot read --decision-namespace: register flags before parsing, even if omitted")
			}
		}
		runs = append(runs, profileRun{profile: p, checks: checks})
	}
	return runs, nil
}

// RunAll returns one report per matching profile. Check the entire selection
// before observing any profile so input errors cannot replace earlier reports.
func RunAll(ctx context.Context, options Options) ([]ConformanceReport, error) {
	o := defaults(options)
	selected, err := selectProfiles(o)
	if err != nil {
		return nil, err
	}
	if len(selected) > 1 && !o.ReportPerAPI {
		return nil, errors.New("each profile has its own report; select one profile or use report-output per-api")
	}
	runs, err := selectChecks(o, selected)
	if err != nil {
		return nil, err
	}
	runs = slices.DeleteFunc(runs, func(p profileRun) bool { return len(p.checks) == 0 })
	if len(runs) == 0 {
		return nil, errors.New("no checks selected")
	}
	for _, p := range runs {
		if err := p.validateEnvironment(p.environment(o)); err != nil {
			return nil, fmt.Errorf("%s: %w", p.name, err)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()
	// Resolve the connection once. A bad kubeconfig or context must not
	// produce writable reports. Preserve diagnostics for a canceled run.
	if ctx.Err() == nil {
		o, err = connect(o)
		if err != nil {
			return nil, err
		}
	}
	reports := make([]ConformanceReport, 0, len(runs))
	errs := make([]error, 0, len(runs))
	for _, p := range runs {
		opts := o
		if len(selected) > 1 {
			opts.SupportedFeatures = slices.DeleteFunc(slices.Clone(o.SupportedFeatures), func(f string) bool {
				return !slices.Contains(p.features, f)
			})
		}
		report, err := run(ctx, opts, p, nil)
		reports = append(reports, report)
		if err != nil {
			if len(selected) > 1 {
				err = fmt.Errorf("%s: %w", p.name, err)
			}
			errs = append(errs, err)
		}
	}
	if len(errs) == 1 {
		return reports, errs[0]
	}
	return reports, errors.Join(errs...)
}

// run observes one profile; invalid is a setup error already found in the options.
func run(ctx context.Context, o Options, p profileRun, invalid error) (ConformanceReport, error) {
	report := newReport(o, p.profile)
	abort := func(err error) (ConformanceReport, error) {
		report.Errors = append(report.Errors, err.Error())
		finish(&report)
		return report, err
	}
	fillAll := func(state Outcome, message string) {
		for _, req := range p.catalog {
			result := outcome(req, state, message)
			if p.checks != nil && !p.checks[req.ID] {
				result = outcome(req, Skipped, excludedByFilter)
			}
			report.Profiles[0].Tests = append(report.Profiles[0].Tests, result)
		}
	}
	failSetup := func(err error) (ConformanceReport, error) {
		fillAll(Unknown, err.Error())
		return abort(err)
	}
	if invalid != nil {
		return failSetup(invalid)
	}
	if len(p.checks) == 0 {
		report.Profiles[0].Name, report.Profiles[0].API = "", ""
		fillAll(Skipped, excludedByFilter)
		return abort(errors.New("no checks selected"))
	}
	if err := ctx.Err(); err != nil {
		return failSetup(err)
	}
	o, err := connect(o)
	if err != nil {
		// Shared connection errors must not produce a writable Run report.
		report.Profiles[0].Name, report.Profiles[0].API = "", ""
		return failSetup(err)
	}
	d := o.Kubernetes.Discovery()
	info, versionErr := serverVersion(ctx, d)
	if versionErr == nil && info != nil {
		report.Environment.KubernetesVersion = info.GitVersion
	}
	if err := ctx.Err(); err != nil {
		return failSetup(err)
	}
	if cause := observationContextError(ctx, versionErr); cause != nil {
		versionErr = cause
	}
	check, err := p.observe(ctx, o, &report, p.checks)
	if check == nil {
		return failSetup(err)
	}
	for _, req := range p.catalog {
		result := outcome(req, Skipped, excludedByFilter)
		if p.checks[req.ID] {
			result = check(req)
		}
		report.Profiles[0].Tests = append(report.Profiles[0].Tests, result)
	}
	if err != nil {
		return abort(err)
	}
	finish(&report)
	if o.RunMode == Submission {
		// The server version is required only for submission. A timeout on
		// this request alone does not invalidate the other observations.
		if versionErr != nil {
			return abort(fmt.Errorf("read Kubernetes version: %w", versionErr))
		}
		if err := ValidateReport(report, true); err != nil {
			return abort(err)
		}
	}
	if report.Result != Success {
		return report, fmt.Errorf("conformance result: %s", report.Result)
	}
	return report, nil
}

// An injected client may time out or cancel a request before the shared
// deadline. Keep that cause available to callers as well as in check results.
func observationContextError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	// A request can time out independently of a caller's cancellation.
	if !errors.Is(err, context.DeadlineExceeded) &&
		(anyRequestError(err, context.Cause(ctx), requestTimedOut) || rateLimitExceedsDeadline(ctx, err)) {
		err = fmt.Errorf("%w: %w", err, context.DeadlineExceeded)
	}
	// net/http can return the caller's cancellation cause instead of
	// ctx.Err(). Preserve the completed request, cancellation and cause.
	if stopped := ctx.Err(); stopped != nil {
		if !errors.Is(err, stopped) {
			err = errors.Join(err, stopped)
		}
		if cause := context.Cause(ctx); !errors.Is(err, cause) {
			err = errors.Join(err, cause)
		}
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return nil
}

func requestTimedOut(err error) bool {
	if _, ok := err.(apierrors.APIStatus); ok {
		return apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err)
	}
	timeout, ok := err.(interface{ Timeout() bool })
	return ok && timeout.Timeout()
}

// A request can wrap or join multiple failures. Looking at only the
// first status or the outermost Timeout method can hide a later cause.
// Ignore the caller's cancellation cause and wrappers that forward it
// (such as url.Error.Timeout), but still visit independent sibling errors.
func anyRequestError(err, cancelCause error, match func(error) bool) bool {
	for ; err != nil; err = errors.Unwrap(err) {
		if match(err) && !errors.Is(cancelCause, err) && !errors.Is(err, cancelCause) {
			return true
		}
		if joined, ok := err.(interface{ Unwrap() []error }); ok {
			return slices.ContainsFunc(joined.Unwrap(), func(child error) bool {
				return anyRequestError(child, cancelCause, match)
			})
		}
	}
	return false
}

func rateLimitExceedsDeadline(ctx context.Context, err error) bool {
	// client-go wraps an untyped x/time/rate error when even the next
	// token would arrive too late. The context is still live at this point.
	_, bounded := ctx.Deadline()
	return bounded && anyRequestError(err, context.Cause(ctx), func(e error) bool {
		return e.Error() == "rate: Wait(n=1) would exceed context deadline"
	})
}

// readNamespace fails setup when a selected namespace is missing. Forbidden is
// tolerated because observing the objects in it does not need namespace access.
func readNamespace(ctx context.Context, o Options, role, namespace string) error {
	if _, err := o.Kubernetes.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{}); err != nil &&
		!apierrors.IsForbidden(err) {
		if cause := observationContextError(ctx, err); cause != nil {
			err = cause
		}
		return fmt.Errorf("read %s namespace %q: %w", role, namespace, err)
	}
	return nil
}

func observeClusterProfiles(
	ctx context.Context,
	o Options,
	r *ConformanceReport,
	checks map[string]bool,
) (func(Requirement) TestResult, error) {
	if err := readNamespace(ctx, o, "inventory", o.Namespace); err != nil {
		return nil, err
	}
	s := snapshot{expected: o.ExpectedClusters}
	s.resources, s.apiError = serverResources(ctx, o.Kubernetes.Discovery())
	if s.apiError != nil {
		s.profileError = s.apiError
	} else if len(checks) != 1 || !checks[CheckNamespaced] {
		var list *cp.ClusterProfileList
		list, s.profileError = o.ClusterInventory.ApisV1alpha2().ClusterProfiles(o.Namespace).List(ctx, metav1.ListOptions{})
		if s.profileError == nil {
			s.profiles = list.Items
		}
	}
	slices.SortFunc(s.profiles, func(a, b cp.ClusterProfile) int { return strings.Compare(a.Name, b.Name) })
	s.managed = slices.DeleteFunc(slices.Clone(s.profiles), func(p cp.ClusterProfile) bool {
		return o.ClusterManager != "" && p.Spec.ClusterManager.Name != o.ClusterManager
	})
	for _, p := range s.profiles {
		r.Environment.ObservedProfiles = append(r.Environment.ObservedProfiles, referenceTo(p.ObjectMeta))
	}
	return func(req Requirement) TestResult { return check(req, s) }, observationContextError(ctx, s.profileError)
}

func finish(r *ConformanceReport) {
	for i := range r.Profiles {
		p := &r.Profiles[i]
		p.Statistics, p.Result = summarize(p.Tests, p.SupportedFeatures)
	}
	r.Result = overall(r)
}

// RunConformance integrates the observer and report writer with a downstream Go test.
func RunConformance(t *testing.T, options Options) {
	t.Helper()
	o := defaults(options)
	ctx := context.Background()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		// The test runner stops the process at its deadline. Leave a tenth
		// of the remaining time (up to one second) for writing the reports.
		reserve := min(time.Second, max(0, time.Until(deadline)/10))
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-reserve))
		defer cancel()
	}
	reports, err := RunAll(ctx, o)
	if err != nil && len(reports) == 0 {
		t.Errorf("%v (no reports written, any existing files are from an earlier run)", err)
		return
	}
	for _, report := range reports {
		if writeErr := WriteReports(o.ReportDirectory, o.ReportFormats, o.ReportPerAPI, report); writeErr != nil {
			t.Errorf("write conformance report: %v", writeErr)
		}
		p := report.Profiles[0]
		t.Logf("%s: %s (%d checks)", p.Name, report.Result, p.Statistics.Total)
	}
	if err != nil {
		t.Error(err)
	}
}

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
	*v.target = s
	return nil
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
	invalid  *bool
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
		*v.target = value
		if v.invalid != nil {
			*v.invalid = false
		}
	}
	return nil
}

// Share caller-owned flags without losing their defaults, type or callbacks.
// Explicit arguments take precedence over Options, then the owner's default.
func (o *Options) bindString(fs *flag.FlagSet, name, usage string, target *string) {
	f := fs.Lookup(name)
	valueFlag := stringFlag{target: target, nonBlank: name == kubeconfigFlag}
	if f == nil {
		fs.Var(&valueFlag, name, usage)
		return
	}
	shared := &sharedStringFlag{owner: f.Value, stringFlag: valueFlag}
	switch name {
	case kubeconfigFlag:
		shared.invalid = &o.invalidKubeconfigFlag
	case schedulerNameFlag:
		shared.invalid = &o.unreadableSchedulerName
	case decisionNamespaceFlag:
		shared.invalid = &o.unreadableDecisionNamespace
	}
	value, readable := readStringFlag(f.Value)
	// pflag calls Value.Set without recording a Go flag visit. After
	// parsing we cannot distinguish omission from an explicit default.
	// Do not guess if that would choose a different path or selector.
	visited := false
	fs.Visit(func(other *flag.Flag) { visited = visited || other == f })
	if fs.Parsed() && !visited && f.Value.String() == f.DefValue && *target != "" && *target != value {
		value, readable = "", false
	}
	// AddGoFlag can set one value without parsing or visiting the Go set.
	if visited || fs.Parsed() || f.Value.String() != f.DefValue {
		*target = value
		if shared.invalid != nil {
			*shared.invalid = !readable || shared.nonBlank && strings.TrimSpace(value) == ""
		}
	} else if *target == "" {
		*target = value
	}
	f.Value = shared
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
	o.bindString(fs, decisionNamespaceFlag, decisionNamespaceUsage, &o.DecisionNamespace)
	o.bindString(fs, schedulerNameFlag, schedulerNameUsage, &o.SchedulerName)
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
	// Only the current flag set can report which arguments were supplied.
	o.invalidKubeconfigFlag = false
	o.unreadableSchedulerName = false
	o.unreadableDecisionNamespace = false
	o.bindString(fs, kubeconfigFlag, "kubeconfig `path` for the inventory cluster", &o.Kubeconfig)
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
	readSharedFlag(kubeconfigFlag, &o.Kubeconfig, &o.invalidKubeconfigFlag)
	readSharedFlag(decisionNamespaceFlag, &o.DecisionNamespace, &o.unreadableDecisionNamespace)
	readSharedFlag(schedulerNameFlag, &o.SchedulerName, &o.unreadableSchedulerName)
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
