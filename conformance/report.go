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
	"bytes"
	"cmp"
	_ "embed"
	"errors"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
	"golang.org/x/net/idna"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	cp "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
)

var commitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

func parseHTTPURL(s string) (*url.URL, bool) {
	u, err := url.Parse(s)
	return u, err == nil && (u.Scheme == "http" || u.Scheme == "https") && validURLHost(u)
}

// Allow underscores in local names, as the Go resolver does.
var hostLabelPattern = regexp.MustCompile(`^[a-zA-Z0-9_]([a-zA-Z0-9_-]{0,61}[a-zA-Z0-9_])?$`)

// url.Parse accepts a second port as part of the hostname, and numeric
// ports outside the TCP destination range. Colons require a bracketed IPv6 literal.
func validURLHost(u *url.URL) bool {
	// net/url permits quotes and angle brackets that net/http rejects in Host.
	if !utf8.ValidString(u.Host) || strings.ContainsAny(u.Host, "\"<>") || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return false
		}
	}
	host := u.Hostname()
	if strings.HasPrefix(u.Host, "[") {
		ip, err := netip.ParseAddr(host)
		return err == nil && ip.Is6()
	}
	// Check internationalized names in the form used for DNS lookups.
	// net/url also accepts placeholders such as $KUBERNETES_SERVICE_HOST.
	if strings.IndexFunc(host, func(r rune) bool { return r > 127 }) >= 0 {
		var err error
		host, err = idna.Lookup.ToASCII(host)
		if err != nil {
			return false
		}
	}
	host = strings.TrimSuffix(host, ".")
	if len(host) > 253 {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if !hostLabelPattern.MatchString(label) {
			return false
		}
	}
	return true
}

func validateMetadata(implementation Implementation, suite Source) error {
	var errs []error
	for _, field := range []struct{ name, value string }{
		{"implementation.mode", implementation.Mode},
		{"implementation.organization", implementation.Organization},
		{"implementation.project", implementation.Project},
		{"implementation.version", implementation.Version},
		{"suite.version", suite.Version},
	} {
		if strings.TrimSpace(field.value) == "" {
			errs = append(errs, fmt.Errorf("%s is required", field.name))
		}
	}
	for _, source := range []struct {
		name  string
		value Source
	}{{"implementation", implementation.Source}, {"suite", suite}} {
		if !commitPattern.MatchString(source.value.Revision) {
			errs = append(errs, fmt.Errorf("%s.revision must be a full source commit", source.name))
		}
		if source.value.Dirty {
			errs = append(errs, fmt.Errorf("%s source must be clean for submission", source.name))
		}
	}
	if _, ok := parseHTTPURL(implementation.URL); !ok {
		errs = append(errs, errors.New("implementation.url must be an absolute HTTP(S) URL"))
	}
	if _, ok := parseHTTPURL(implementation.Reproduction); !ok {
		errs = append(
			errs,
			errors.New(
				"implementation.reproduction must identify a reproducible source artifact with an absolute HTTP(S) URL",
			),
		)
	}
	if len(implementation.Contact) == 0 {
		errs = append(errs, errors.New("implementation.contact is required"))
	}
	for _, contact := range implementation.Contact {
		if strings.TrimSpace(contact) == "" {
			errs = append(errs, errors.New("implementation.contact entries must not be empty"))
		}
	}
	return errors.Join(errs...)
}

// ValidateReport verifies the complete catalog and recomputes the result. A
// submission is tied to this catalog; use the matching suite for other catalogs.
func ValidateReport(r ConformanceReport, submission bool) error {
	if r.APIVersion != ReportAPIVersion || r.Kind != ReportKind {
		return fmt.Errorf("unsupported report schema %s/%s", r.APIVersion, r.Kind)
	}
	if _, err := time.Parse(time.RFC3339Nano, r.Date); err != nil {
		return fmt.Errorf("invalid report date: %w", err)
	}
	if err := validateRunMode(r.RunMode); err != nil {
		return err
	}
	if len(r.Profiles) != 1 {
		return errors.New("report must contain the selected producer profile exactly once")
	}
	p, ok := lookupProfile(r.Profiles[0].Name)
	if !ok {
		return errors.New("unknown profile, API, or role")
	}
	if r.Specification != p.spec || r.Suite.CatalogDigest != p.digest() {
		return errors.New("unknown specification or check catalog; validate with the matching suite revision")
	}
	if r.API.GroupVersion != cp.GroupVersion.String() || r.API.Revision != APIRevision {
		return errors.New("unknown tested API revision")
	}
	if err := p.validateEnvironment(r.Environment); err != nil {
		return err
	}
	if err := validateProfile(r.Profiles[0], p); err != nil {
		return err
	}
	if r.Result != overall(&r) {
		return errors.New("overall result does not match profile results and errors")
	}
	if submission {
		return validateSubmission(r, p)
	}
	return nil
}

func validateSubmission(r ConformanceReport, p profile) error {
	if r.RunMode != Submission {
		return errors.New("development reports cannot be submitted")
	}
	if err := validateMetadata(r.Implementation, r.Suite.Source); err != nil {
		return err
	}
	if strings.TrimSpace(r.Environment.KubernetesVersion) == "" {
		return errors.New("observed Kubernetes version is required for submission")
	}
	if r.Result != Success && r.Result != Partial {
		return fmt.Errorf("%s reports cannot be accepted as conformance submissions", r.Result)
	}
	for _, test := range r.Profiles[0].Tests {
		if strings.TrimSpace(test.Message) == excludedByFilter {
			return fmt.Errorf("submission cannot exclude check %s by test filter", test.ID)
		}
	}
	kind, namespace, observed := p.observed(r.Environment)
	if len(observed) == 0 {
		return fmt.Errorf("submission must identify observed %ss", kind)
	}
	objects := map[types.NamespacedName]bool{}
	uids := map[string]types.NamespacedName{}
	for _, object := range observed {
		key := types.NamespacedName{Namespace: object.Namespace, Name: object.Name}
		if object.Namespace != namespace || len(validation.IsDNS1123Subdomain(object.Name)) != 0 ||
			strings.TrimSpace(object.UID) == "" || strings.TrimSpace(object.ResourceVersion) == "" || objects[key] {
			return fmt.Errorf("invalid observed %s %q", kind, key)
		}
		if first, ok := uids[object.UID]; ok {
			return fmt.Errorf("observed %s UID %q is shared by %s and %s", kind, object.UID, first, key)
		}
		objects[key] = true
		uids[object.UID] = key
	}
	if p.api == PlacementDecisionAPI {
		return validateSliceEvidence(r.Profiles[0].Tests, r.Environment)
	}
	return validateManagedProfiles(r.Profiles[0].Tests, r.Environment)
}

// The uniqueness check uses the entire inventory. Only the selected manager's
// profiles count toward the expected number of clusters.
func validateManagedProfiles(tests []TestResult, env Environment) error {
	managed := 0
	var invalidLabelValue string
	for _, p := range env.ObservedProfiles {
		if p.ClusterManager == nil {
			return fmt.Errorf("missing cluster manager for %s", p.Name)
		}
		if env.ClusterManager == "" || *p.ClusterManager == env.ClusterManager {
			managed++
			// v1alpha1 allowed manager names that cannot appear on a label.
			if len(content.IsLabelValue(*p.ClusterManager)) != 0 {
				invalidLabelValue = *p.ClusterManager
			}
		}
	}
	if managed == 0 {
		return fmt.Errorf("no observed profile matches cluster manager %q", env.ClusterManager)
	}
	if env.ExpectedClusters > 0 && managed != env.ExpectedClusters {
		return fmt.Errorf("expectedClusters %d is inconsistent with %d managed profiles", env.ExpectedClusters, managed)
	}
	for _, test := range tests {
		if test.ID == CheckManagerPresence && test.Outcome == Passed && invalidLabelValue != "" {
			return fmt.Errorf("cluster manager %q is not a valid label value", invalidLabelValue)
		}
		if test.ID == CheckRepresentation && test.Outcome != Passed {
			return fmt.Errorf("%s is inconsistent with the observed profiles", test.ID)
		}
	}
	return nil
}

// Replay the checks that depend only on the recorded slice metadata.
func validateSliceEvidence(tests []TestResult, env Environment) error {
	decisions := make([]cp.PlacementDecision, 0, len(env.ObservedDecisions)+len(env.RelatedDecisions))
	for _, group := range [][]ObservedDecision{env.ObservedDecisions, env.RelatedDecisions} {
		for _, record := range group {
			if record.SchedulerName == nil || record.Labels == nil {
				return fmt.Errorf("missing schedulerName or labels for %s", record.Name)
			}
			var d cp.PlacementDecision
			d.Namespace, d.Name = record.Namespace, record.Name
			d.SchedulerName = *record.SchedulerName
			d.Labels = make(map[string]string, len(record.Labels))
			for key, value := range record.Labels {
				if value == nil || !slices.Contains(recordedDecisionLabels, key) || len(content.IsLabelValue(*value)) != 0 {
					return fmt.Errorf("invalid recorded label %q on %s", key, record.Name)
				}
				d.Labels[key] = *value
			}
			decisions = append(decisions, d)
		}
	}
	s := decisionSnapshot{schedulerName: env.SchedulerName}
	s.selectDecisions(decisions)
	// References already have distinct names. Selection preserves input order.
	sameName := func(d cp.PlacementDecision, r ObservedDecision) bool { return d.Name == r.Name }
	if len(s.decisions) == 0 || !slices.EqualFunc(s.decisions, env.ObservedDecisions, sameName) ||
		!slices.EqualFunc(s.relatedDecisions(), env.RelatedDecisions, sameName) {
		return errors.New("observed or related decisions do not match the scheduler selection")
	}
	for _, test := range tests {
		switch test.ID {
		case CheckDecisionKeyCorrelation, CheckDecisionIndexOrdering, CheckSliceNameMatchesIndex,
			CheckSchedulerNamePresence, CheckPlacementKeyPresence:
			if checkDecisions(test.Requirement, s).Outcome != test.Outcome {
				return fmt.Errorf("%s is inconsistent with the observed decisions", test.ID)
			}
		}
	}
	return nil
}

func validateProfile(pr ProfileReport, p profile) error {
	if pr.API != p.api || pr.Role != RoleProducer {
		return errors.New("unknown profile, API, or role")
	}
	if err := validateFeatures(pr.SupportedFeatures, p.features); err != nil {
		return fmt.Errorf("profile %s: %w", p.name, err)
	}
	if len(pr.Tests) != len(p.catalog) {
		return fmt.Errorf("incomplete catalog: expected %d checks, got %d", len(p.catalog), len(pr.Tests))
	}
	seen := map[string]bool{}
	for _, t := range pr.Tests {
		if seen[t.ID] {
			return fmt.Errorf("duplicate check %q", t.ID)
		}
		seen[t.ID] = true
		idx := slices.IndexFunc(p.catalog, func(req Requirement) bool { return req.ID == t.ID })
		if idx < 0 || t.Requirement != p.catalog[idx] {
			return fmt.Errorf("unknown or modified requirement %q", t.ID)
		}
		switch t.Outcome {
		case Passed, Failed, Skipped, Unknown, NotSupported:
		default:
			return fmt.Errorf("invalid outcome %q for %s", t.Outcome, t.ID)
		}
		if t.Outcome != Passed && strings.TrimSpace(t.Message) == "" {
			return fmt.Errorf("%s requires a reason for %s", t.ID, t.Outcome)
		}
		if t.Outcome == NotSupported && !t.Optional() {
			return fmt.Errorf("required check %s cannot be not-supported", t.ID)
		}
	}
	stats, result := summarize(pr.Tests, pr.SupportedFeatures)
	if stats != pr.Statistics || result != pr.Result {
		return errors.New("profile statistics or result does not match its checks")
	}
	return nil
}

func ReadReport(path string) (ConformanceReport, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return ConformanceReport{}, err
	}
	return decodeReport(path, data)
}

func decodeReport(path string, data []byte) (ConformanceReport, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	var report ConformanceReport
	if err := decoder.Decode(&report); err != nil {
		return report, fmt.Errorf("decode %s: %w", path, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return report, fmt.Errorf("%s must contain exactly one report document", path)
	}
	return report, nil
}

//go:embed report_template.gohtml
var reportHTML string

var htmlReport = template.Must(template.New("report").Parse(reportHTML))

// WriteReports atomically replaces each file after rendering is complete.
// Pass "." to write in the current directory. An empty path is invalid.
func WriteReports(dir string, formats []string, perAPI bool, r ConformanceReport) error {
	return writeReports(dir, formats, perAPI, []ConformanceReport{r})
}

// Check every selected destination before replacing the first file. Each
// rename is atomic, but a later I/O failure can still interrupt the batch.
func writeReports(dir string, formats []string, perAPI bool, reports []ConformanceReport) error {
	if len(formats) == 0 {
		return errors.New("at least one report format is required")
	}
	if err := validateFormats(formats); err != nil {
		return err
	}
	var uniqueFormats []string
	for _, format := range formats {
		if !slices.Contains(uniqueFormats, format) {
			uniqueFormats = append(uniqueFormats, format)
		}
	}
	for _, r := range reports {
		if len(r.Profiles) != 1 {
			return errors.New("report output requires exactly one profile")
		}
		p, ok := lookupProfile(r.Profiles[0].Name)
		if !ok || p.api != r.Profiles[0].API {
			return errors.New("report output requires a registered profile and matching API")
		}
	}
	dir = reportDirectoryPath(dir)
	// Resolve all directory components before checking for conflicts. A
	// missing directory followed by ".." can mask an existing report.
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	bases := make([]string, len(reports))
	for i, r := range reports {
		base, err := reportBase(dir, uniqueFormats, perAPI, r.Profiles[0].API)
		if err != nil {
			return err
		}
		bases[i] = base
	}
	var errs []error
	for i, r := range reports {
		for _, format := range uniqueFormats {
			path := bases[i] + "." + format
			if err := writeReport(path, format, r); err != nil {
				errs = append(errs, fmt.Errorf("write %s: %w", path, err))
			}
		}
	}
	return errors.Join(errs...)
}

// On Windows, "C:" means the current directory on C. Appending a
// separator directly would put both temporary and final files in the root.
func reportDirectoryPath(dir string) string {
	if strings.HasSuffix(dir, ":") && filepath.VolumeName(dir) == dir {
		return dir + "."
	}
	return dir
}

// A missing destination and a dangling directory symlink can both return
// os.ErrNotExist. Check that the CLI can actually create a file here.
func checkReportDirectory(dir string) error {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".conformance-*")
	if err != nil {
		return err
	}
	return errors.Join(file.Close(), os.Remove(file.Name()))
}

// Check once before the CLI observes the cluster and again before writing.
// Rename replaces a final symlink itself, without following it to its target.
func reportBase(dir string, formats []string, perAPI bool, api string) (string, error) {
	base := "report"
	if perAPI {
		base += "-" + strings.ToLower(api)
	}
	// Preserve the directory exactly as the filesystem sees it. Cleaning
	// link/.. before following the symlink could replace a different report.
	if dir != "" {
		if !os.IsPathSeparator(dir[len(dir)-1]) {
			dir += string(os.PathSeparator)
		}
		base = dir + base
	}
	for _, format := range formats {
		path := base + "." + format
		info, err := os.Lstat(path)
		if err != nil && !os.IsNotExist(err) {
			return "", err
		}
		if err == nil && !info.Mode().IsRegular() && info.Mode()&os.ModeSymlink == 0 {
			return "", fmt.Errorf("report path %q cannot be replaced", path)
		}
	}
	return base, nil
}

func writeReport(path, format string, r ConformanceReport) error {
	var data bytes.Buffer
	if format == ReportFormatHTML {
		if err := htmlReport.Execute(&data, r); err != nil {
			return err
		}
	} else {
		encoder := yaml.NewEncoder(&data)
		encoder.SetIndent(2)
		if err := encoder.Encode(r); err != nil {
			return err
		}
		if err := encoder.Close(); err != nil {
			return err
		}
	}
	return atomicWrite(path, data.Bytes())
}

func validateFormats(formats []string) error {
	for _, format := range formats {
		if format != ReportFormatHTML && format != ReportFormatYAML {
			return fmt.Errorf("unknown report format %q", format)
		}
	}
	return nil
}

func atomicWrite(path string, data []byte) (err error) {
	dir, _ := filepath.Split(path)
	file, err := os.CreateTemp(dir, ".conformance-*")
	if err != nil {
		return err
	}
	temp := file.Name()
	defer func() {
		removeErr := os.Remove(temp)
		if removeErr != nil && !os.IsNotExist(removeErr) {
			err = errors.Join(err, removeErr)
		}
	}()
	_, err = file.Write(data)
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err = os.Chmod(temp, 0644); err != nil {
		return err
	}
	return os.Rename(temp, path)
}

type matrixEntry struct {
	report ConformanceReport
	path   string
}

// matrixGroup is the exact profile, specification, suite, and API tuple a report was tested against.
type matrixGroup struct{ profile, spec, suite, api string }

// Quote submitted values so Markdown cannot
// format names such as prod-__eu__-fleet or collapse significant spaces.
// Encode the code span and table delimiters inside the quoted string.
func matrixValue(name string) string {
	if name == "" {
		return ""
	}
	escape := strings.NewReplacer("`", "\\x60", "|", "\\x7c")
	quoted := strconv.Quote(name)
	if strings.Trim(name, " ") != name || strings.Contains(name, "  ") {
		quoted = strings.ReplaceAll(quoted, " ", `\x20`)
	}
	return "`" + escape.Replace(quoted) + "`"
}

// featureStatus is "Unclaimed", "passed", or the first non-passing outcome of a claimed feature.
func featureStatus(p ProfileReport, feature string) string {
	if !slices.Contains(p.SupportedFeatures, feature) {
		return "Unclaimed"
	}
	for _, t := range p.Tests {
		if t.Feature == feature && t.Outcome != Passed {
			return string(t.Outcome)
		}
	}
	return string(Passed)
}

// GenerateMatrix includes every accepted report, grouped by the exact tested
// suite/specification/API tuple; partial results never appear as conformant.
func GenerateMatrix(reportsDirectory string, w io.Writer) error {
	entries := []matrixEntry{}
	// Keep the root intact, including symlinks followed by "..". Walk
	// relative paths so the matrix reads the same files the writer used.
	dir := os.DirFS(reportDirectoryPath(reportsDirectory))
	err := fs.WalkDir(dir, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		ext := filepath.Ext(path)
		if ext != ".yaml" && ext != ".yml" {
			return nil
		}
		data, err := fs.ReadFile(dir, path)
		if err != nil {
			return err
		}
		r, err := decodeReport(path, data)
		if err != nil {
			return err
		}
		if err = ValidateReport(r, true); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		entries = append(entries, matrixEntry{report: r, path: path})
		return nil
	})
	if err != nil {
		return fmt.Errorf("read reports in %q: %w", reportsDirectory, err)
	}
	slices.SortFunc(entries, func(a, b matrixEntry) int {
		x, y := a.report, b.report
		return cmp.Or(
			cmp.Compare(x.Profiles[0].Name, y.Profiles[0].Name),
			cmp.Compare(x.Specification.Revision, y.Specification.Revision),
			cmp.Compare(x.Suite.Revision, y.Suite.Revision),
			cmp.Compare(x.API.Revision, y.API.Revision),
			cmp.Compare(x.Implementation.Organization, y.Implementation.Organization),
			cmp.Compare(x.Implementation.Project, y.Implementation.Project),
			cmp.Compare(x.Implementation.Version, y.Implementation.Version),
			cmp.Compare(x.Implementation.Mode, y.Implementation.Mode),
			cmp.Compare(x.Date, y.Date),
			cmp.Compare(a.path, b.path),
		)
	})
	var out bytes.Buffer
	out.WriteString(
		"# Cluster Inventory API conformance\n\nEach row is a submitted run. " +
			"Only success denotes conformance for the required checks and claimed features. " +
			"Unclaimed recommendations remain visible in the linked report.\n\n",
	)
	if len(entries) == 0 {
		out.WriteString("No accepted reports.\n")
	}
	var group matrixGroup
	multipleProfiles := len(entries) > 1 &&
		entries[0].report.Profiles[0].Name != entries[len(entries)-1].report.Profiles[0].Name
	for _, e := range entries {
		r := e.report
		p := r.Profiles[0]
		def, _ := lookupProfile(p.Name)
		_, namespace, _ := def.observed(r.Environment)
		filterColumn, filter := "Manager filter", r.Environment.ClusterManager
		if p.API == PlacementDecisionAPI {
			filterColumn, filter = "Scheduler filter", r.Environment.SchedulerName
		}
		if g := (matrixGroup{p.Name, r.Specification.Revision, r.Suite.Revision, r.API.Revision}); g != group {
			if group.profile != "" {
				out.WriteByte('\n')
			}
			heading := r.API.GroupVersion
			if multipleProfiles {
				heading += " · " + p.Name
			}
			group = g
			columns := slices.Concat(
				[]string{"Implementation", "Version / commit", "Mode", "Profile", "Result"},
				[]string{def.namespaceColumn, filterColumn, "Run date"},
				def.features,
				[]string{"Report"},
			)
			fmt.Fprintf(
				&out,
				"## %s\n\nSpecification: `%s` · Suite: `%s` · API types: `%s`\n\n",
				heading,
				r.Specification.Revision,
				r.Suite.Revision,
				r.API.Revision,
			)
			if p.API == PlacementDecisionAPI {
				out.WriteString("With a scheduler filter, SchedulerName covers only selected slices. " +
					"Counts of unattributed slices in the YAML are diagnostics and are not independently verified.\n\n")
			}
			fmt.Fprintf(&out, "| %s |\n|%s\n", strings.Join(columns, " | "), strings.Repeat("---|", len(columns)))
		}
		fmt.Fprintf(
			&out,
			"| %s / %s | %s / `%s` | %s | %s | %s | %s | %s | %s |",
			matrixValue(r.Implementation.Organization),
			matrixValue(r.Implementation.Project),
			matrixValue(r.Implementation.Version),
			r.Implementation.Revision,
			matrixValue(r.Implementation.Mode),
			p.Name,
			p.Result,
			namespace,
			matrixValue(filter),
			r.Date,
		)
		for _, f := range def.features {
			fmt.Fprintf(&out, " %s |", featureStatus(p, f))
		}
		u := url.URL{Path: e.path}
		fmt.Fprintf(&out, " [YAML](%s) |\n", u.String())
	}
	_, err = w.Write(out.Bytes())
	return err
}
