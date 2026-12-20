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
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/client-go/rest"
	restfake "k8s.io/client-go/rest/fake"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

func TestUnitCustomTransportKeepsCompletedListOnCancellation(t *testing.T) {
	server := httptest.NewTLSServer(observationHandler(t, func(http.ResponseWriter, *http.Request) bool { return false }))
	defer server.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
		resp, err := server.Client().Transport.RoundTrip(req)
		if err != nil || !strings.HasSuffix(req.URL.Path, "/clusterprofiles") {
			return resp, err
		}
		data, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return nil, err
		}
		resp.Body = io.NopCloser(bytes.NewReader(data))
		cancel()
		return resp, nil
	})
	o := Options{
		Config:    &rest.Config{Host: server.URL, Transport: client.Transport},
		Namespace: testInventory, ExpectedClusters: 2,
	}
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	o.Config.BearerTokenFile = token
	r, err := Run(ctx, o)
	if r.Result != Failure || len(r.Environment.ObservedProfiles) != 1 ||
		findResult(t, r, CheckRepresentation).Outcome != Failed {
		t.Fatalf("lost completed inventory mismatch: result=%s err=%v", r.Result, err)
	}
}

func TestUnitFileTokenKeepsCompletedUnauthorizedResponse(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := restfake.CreateHTTPClient(func(*http.Request) (*http.Response, error) {
		cancel()
		return &http.Response{
			StatusCode: http.StatusUnauthorized,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body: io.NopCloser(strings.NewReader(
				`{"kind":"Status","apiVersion":"v1","status":"Failure","code":401,"message":"expired file token"}`)),
		}, nil
	})
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	o, _, _ := sampleOptions()
	o.Kubernetes, o.ClusterInventory = nil, nil
	o.Config = &rest.Config{Host: "https://hub.example", Transport: client.Transport, BearerTokenFile: token}
	r, err := Run(ctx, o)
	if !errors.Is(err, context.Canceled) || !strings.Contains(strings.Join(r.Errors, " "), "expired file token") {
		t.Fatalf("lost authentication failure or cancellation: %v, %v", err, r.Errors)
	}
}

func TestUnitUnauthorizedResponseSurvivesBlockedRefresh(t *testing.T) {
	// Simulate the credential wrapper waiting for new credentials after
	// its transport has returned an HTTP 401 to it.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	body, writer := io.Pipe()
	defer func() { _ = body.Close() }()
	go func() {
		// Deliver the body after the headers. Cancel only once the client
		// has consumed it, while the refresh is still waiting.
		_, _ = io.WriteString(writer,
			`{"kind":"Status","apiVersion":"v1","status":"Failure","code":401,"message":"expired credential"}`)
		cancel()
		_ = writer.Close()
	}()
	server := restfake.CreateHTTPClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusUnauthorized,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       body,
		}, nil
	})
	inner := authenticatedTransport{RoundTripper: server.Transport, refreshOnUnauthorized: true}
	refresh := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
		resp, err := inner.RoundTrip(req)
		<-release
		return resp, err
	})
	o, _, _ := sampleOptions()
	o.Kubernetes, o.ClusterInventory = nil, nil
	o.Config = &rest.Config{Host: "https://hub.example", Transport: observationTransport{refresh.Transport}}
	result := waitObservation(t, startObservation(ctx, o))
	if !errors.Is(result.err, context.Canceled) ||
		!strings.Contains(strings.Join(result.report.Errors, " "), "expired credential") {
		t.Fatalf("lost rejection during refresh: %v, %v", result.err, result.report.Errors)
	}
}

func TestUnitKubeconfigReadRespectsObservationDeadline(t *testing.T) {
	// Hold the writer open to simulate an unresponsive credential source.
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = write.Close()
		_ = read.Close()
	}()
	path := fmt.Sprintf("/dev/fd/%d", read.Fd())
	if _, err := os.Stat(path); err != nil {
		t.Skip("file descriptors are not available as paths")
	}
	o := Options{Namespace: testInventory, Kubeconfig: path, Timeout: 500 * time.Millisecond}
	result := waitObservation(t, startObservation(t.Context(), o))
	if !errors.Is(result.err, context.DeadlineExceeded) ||
		WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, result.report) == nil {
		t.Fatalf("blocked kubeconfig read produced writable output or lost deadline: %v", result.err)
	}
}

func TestUnitTokenPipeCannotFallBackToInlineToken(t *testing.T) {
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = read.Close() }()
	if err := write.Close(); err != nil {
		t.Fatal(err)
	}
	path := fmt.Sprintf("/dev/fd/%d", read.Fd())
	if _, err := os.Stat(path); err != nil {
		t.Skip("file descriptors are not available as paths")
	}
	var hits atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()
	o := Options{Namespace: testInventory, Config: &rest.Config{
		Host: server.URL, Transport: server.Client().Transport, BearerToken: "initial", BearerTokenFile: path,
	}}
	if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 || hits.Load() != 0 {
		t.Fatalf("pipe produced %d reports and %d requests: %v", len(reports), hits.Load(), err)
	}
}

func TestUnitCancellationStopsWaitingForClientSetup(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	o, _, _ := sampleOptions()
	o.Kubernetes, o.ClusterInventory = nil, nil
	o.Config = &rest.Config{
		Host: "https://hub.example",
		WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
			close(entered)
			<-release
			return rt
		},
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	done := startObservation(ctx, o)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("client setup did not start")
	}
	cause := errors.New("stop setup")
	cancel(cause)
	result := waitObservation(t, done)
	if !errors.Is(result.err, context.Canceled) || !errors.Is(result.err, cause) ||
		WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, result.report) == nil {
		t.Fatalf("incomplete setup produced writable output or lost cancellation: %v", result.err)
	}
}

func TestUnitCancellationStopsWaitingForAuthentication(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	body, writer := io.Pipe()
	defer func() {
		_ = body.Close()
		_ = writer.Close()
	}()
	client := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
		close(entered)
		<-release
		req.Header.Set("Authorization", "Bearer late")
		return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
	})
	o, _, _ := sampleOptions()
	// Model a blocked authentication wrapper independently of the HTTP exchange.
	o.Config = &rest.Config{Host: "https://hub.example", Transport: observationTransport{client.Transport}}
	o.Kubernetes, o.ClusterInventory = nil, nil
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := startObservation(ctx, o)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("authentication did not start")
	}
	cancel()
	result := waitObservation(t, done)
	if !errors.Is(result.err, context.Canceled) || result.report.Result != Undetermined {
		t.Fatalf("lost cancellation: %v, %s", result.err, result.report.Result)
	}
	unblock()
	closed := make(chan error, 1)
	go func() {
		_, err := writer.Write([]byte("late response"))
		closed <- err
	}()
	select {
	case err := <-closed:
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("unexpected late response write: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("late response body was not closed")
	}
}

func TestUnitRunAllRejectsInvalidConnectionBeforeObservation(t *testing.T) {
	o, _, _ := decisionOptions(t)
	o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
	o.ReportPerAPI = true
	o.Kubernetes, o.ClusterInventory = nil, nil
	o.Kubeconfig = filepath.Join(t.TempDir(), "missing")
	for _, timeout := range []time.Duration{time.Second, time.Nanosecond} {
		o.Timeout = timeout
		// When the budget has already expired the loader may never start.
		setupError := func(err error) bool {
			return errors.Is(err, os.ErrNotExist) || timeout == time.Nanosecond && errors.Is(err, context.DeadlineExceeded)
		}
		if reports, err := RunAll(t.Context(), o); !setupError(err) || len(reports) != 0 {
			t.Fatalf("invalid kubeconfig produced %d reports, err=%v", len(reports), err)
		}
		for _, api := range o.APIs {
			single := o
			single.APIs = []string{api}
			r, err := Run(t.Context(), single)
			if !setupError(err) || WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, r) == nil {
				t.Fatalf("%s: invalid kubeconfig produced writable diagnostics or lost error: %v", api, err)
			}
		}
	}
}

func TestUnitProfileErrorCannotHideInvalidConnection(t *testing.T) {
	for _, api := range []string{ClusterProfileAPI, PlacementDecisionAPI} {
		o := Options{APIs: []string{api}, Kubeconfig: filepath.Join(t.TempDir(), "missing")}
		r, err := Run(t.Context(), o)
		if !errors.Is(err, os.ErrNotExist) || WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, r) == nil {
			t.Fatalf("%s: missing namespace hid invalid kubeconfig: %v", api, err)
		}
	}
}

func TestUnitOneInjectedClientNeedsExplicitConnection(t *testing.T) {
	for _, keepKubernetes := range []bool{true, false} {
		o, k, c := sampleOptions()
		if keepKubernetes {
			o.ClusterInventory = nil
		} else {
			o.Kubernetes = nil
		}
		reports, err := RunAll(t.Context(), o)
		if err == nil || !strings.Contains(err.Error(), "one client") ||
			len(reports) != 0 || len(k.Actions())+len(c.Actions()) != 0 {
			t.Fatalf("missing connection for second client: reports=%d err=%v", len(reports), err)
		}
	}
}

func TestUnitRejectsUnusedConnectionSettings(t *testing.T) {
	server := observationServer(t, func(http.ResponseWriter, *http.Request) bool {
		t.Error("conflicting connection settings reached the API")
		return false
	})
	config := &rest.Config{Host: server.URL}
	for _, tc := range []struct {
		name        string
		config      *rest.Config
		contextName string
		kubeconfig  string
		injectBoth  bool
	}{
		{"config and context", config, "missing", "", false},
		{"config and path", config, "", "missing", false},
		{"clients and context", nil, "missing", "", true},
		{"clients and path", nil, "", "missing", true},
		{"clients and config", config, "", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, k, c := sampleOptions(sampleProfile("a", testInventory, "id-a"))
			if !tc.injectBoth {
				o.Kubernetes, o.ClusterInventory = nil, nil
			}
			o.Context, o.Kubeconfig = tc.contextName, tc.kubeconfig
			o.Config = tc.config
			if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 {
				t.Fatalf("ignored connection produced %d reports, err=%v", len(reports), err)
			}
			r, err := Run(t.Context(), o)
			if err == nil || WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, r) == nil {
				t.Fatal("ignored connection produced a writable report")
			}
			if len(k.Actions()) != 0 || len(c.Actions()) != 0 {
				t.Fatal("used injected clients despite a conflicting connection")
			}
		})
	}
}

func TestUnitRESTConfigRequiresServer(t *testing.T) {
	for _, host := range []string{"", "https:/", "https:", "http://", "https://:443",
		"http://$KUBERNETES_SERVICE_HOST:8080", "https://\u3000:443", "https://-invalid.local", "https://%FF",
		"http://<cluster>:8080", "https://example\".test",
		"https://hub.example?cluster=west", "https://hub.example/prefix#west"} {
		o, _, _ := sampleOptions()
		client := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
			t.Errorf("invalid server %q redirected to %s", host, req.URL)
			return nil, errors.New("unexpected request")
		})
		o.Kubernetes, o.ClusterInventory = nil, nil
		o.Config = &rest.Config{Host: host, Transport: client.Transport}
		if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 {
			t.Errorf("server %q produced %d reports, err=%v", host, len(reports), err)
		}
	}
}

func TestUnitRESTServerPreservesRoutingPrefix(t *testing.T) {
	api := observationServer(t, func(http.ResponseWriter, *http.Request) bool { return false })
	for _, tc := range []struct {
		prefix, wirePrefix string // An empty wire prefix means no requests are allowed.
	}{
		{"/clusters/west/", "/clusters/west"},
		{"/clusters/*!'()[]", "/clusters/%2A%21%27%28%29%5B%5D"},
		{"/clusters/東京*", "/clusters/%E6%9D%B1%E4%BA%AC%2A"},
		{"/clusters/*%2Fwest", ""},
		{"/clusters/west%20zone", "/clusters/west%20zone"},
		{"/clusters/東京%20west", "/clusters/%E6%9D%B1%E4%BA%AC%20west"},
		{"/clusters/%e6%9d%b1", "/clusters/%E6%9D%B1"},
		{"/clusters/east%2Fwest", ""},
		{"/clusters/east%2fwest", ""},
		{"/clusters/東京%2F東", ""},
		{"/clusters/east zone%2fwest", ""},
		{"/clusters/東京/%41", ""},
		{"/", "/"},
		{"//", ""},
		{"/clusters//west", ""},
		{"/clusters/../west", ""},
		{"/clusters/%2e/west", ""},
	} {
		t.Run(tc.prefix, func(t *testing.T) {
			prefix, err := url.PathUnescape(strings.TrimSuffix(tc.prefix, "/"))
			if err != nil {
				t.Fatal(err)
			}
			var hits atomic.Int32
			gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				hits.Add(1)
				if !strings.HasPrefix(req.URL.EscapedPath(), strings.TrimSuffix(tc.wirePrefix, "/")+"/") {
					t.Errorf("request lost gateway prefix: %s", req.URL.EscapedPath())
					http.NotFound(w, req)
					return
				}
				http.StripPrefix(prefix, api.Config.Handler).ServeHTTP(w, req)
			}))
			defer gateway.Close()
			o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
			o.Kubernetes, o.ClusterInventory = nil, nil
			o.Config = &rest.Config{Host: gateway.URL + tc.prefix}
			rs, err := RunAll(t.Context(), o)
			if tc.wirePrefix != "" {
				if err != nil || len(rs) != 1 || hits.Load() == 0 {
					t.Fatalf("expected gateway requests, reports=%d, err=%v", len(rs), err)
				}
			} else if err == nil || len(rs) != 0 || hits.Load() != 0 {
				t.Fatalf("ambiguous prefix reached observation: hits=%d, reports=%d, err=%v", hits.Load(), len(rs), err)
			}
		})
	}
}

func TestUnitKubeconfigErrorIdentifiesOnlyTheFailedFile(t *testing.T) {
	dir := t.TempDir()
	valid, broken := filepath.Join(dir, "valid.yaml"), filepath.Join(dir, "broken.yaml")
	if err := os.WriteFile(valid, []byte("apiVersion: v1\nkind: Config\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(broken, []byte("users: ["), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", valid+string(os.PathListSeparator)+broken)
	_, err := loadKubeconfig(Options{Context: testOther})
	if err == nil || !strings.Contains(err.Error(), "broken.yaml") ||
		!strings.Contains(err.Error(), "line 1") || strings.Contains(err.Error(), "valid.yaml") {
		t.Fatalf("expected the failing kubeconfig path: %v", err)
	}
}

func TestUnitRESTCredentialsRequireTLS(t *testing.T) {
	var hits atomic.Int32
	server := observationServer(t, func(http.ResponseWriter, *http.Request) bool {
		hits.Add(1)
		return false
	})
	for _, host := range []string{server.URL, strings.TrimPrefix(server.URL, "http://")} {
		o, _, _ := sampleOptions()
		o.Kubernetes, o.ClusterInventory = nil, nil
		for _, cfg := range []*rest.Config{
			{Host: host, BearerToken: "dummy"},
			{Host: host, TLSClientConfig: rest.TLSClientConfig{ServerName: "hub"}},
		} {
			o.Config = cfg
			rs, err := RunAll(t.Context(), o)
			if n := hits.Swap(0); err == nil || len(rs) != 0 || n != 0 {
				t.Errorf("expected setup error before a plaintext request, hits=%d reports=%d, err=%v", n, len(rs), err)
			}
		}
	}
}

func TestUnitRESTConfigChecksInlineTokenEvenWithTokenFile(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewTLSServer(observationHandler(t, func(http.ResponseWriter, *http.Request) bool {
		hits.Add(1)
		return false
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "token")
	const contents = "current\n"
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, token string
		valid       bool
	}{
		{"leading newline", "\nother", false},
		{"rotated file", "previous\n", true},
		{"rotated file CRLF", "previous\r\n", true},
		{"empty line", "\n", false},
		{"empty CRLF", "\r\n", false},
		{"multiple trailing newlines", "other\n\n", false},
		{"trailing space", "other ", false},
		{"leading space", " current", false},
		{"trailing tab", "current\t", false},
		{"client-go file copy", contents, true},
		{"valid fallback", "other", true},
		{"file only", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hits.Store(0)
			o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
			o.ClusterInventory, o.Kubernetes = nil, nil
			o.Config = &rest.Config{
				Host: server.URL, Transport: server.Client().Transport, BearerToken: tc.token, BearerTokenFile: path,
			}
			rs, err := RunAll(t.Context(), o)
			if tc.valid {
				if err != nil || len(rs) != 1 || hits.Load() == 0 {
					t.Fatalf("expected an observation, got %d reports, %v", len(rs), err)
				}
			} else if err == nil || len(rs) != 0 || hits.Load() != 0 {
				t.Fatalf("invalid fallback allowed %d requests, %d reports, %v", hits.Load(), len(rs), err)
			}
			if o.Config.BearerToken != tc.token {
				t.Fatal("changed the caller's REST configuration")
			}
		})
	}
}

func TestUnitInvalidRESTCredentialsStopBeforeObservation(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewTLSServer(observationHandler(t, func(http.ResponseWriter, *http.Request) bool {
		hits.Add(1)
		return false
	}))
	defer server.Close()
	emptyCA := filepath.Join(t.TempDir(), "empty-ca.crt")
	if err := os.WriteFile(emptyCA, nil, 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "multiline")
	if err := os.WriteFile(path, []byte("one\ntwo\n"), 0600); err != nil {
		t.Fatal(err)
	}
	provider := &clientcmdapi.ExecConfig{
		Command:         filepath.Join(t.TempDir(), "missing"),
		APIVersion:      "client.authentication.k8s.io/v1",
		InteractiveMode: clientcmdapi.NeverExecInteractiveMode,
	}
	noMode := provider.DeepCopy()
	noMode.Command = os.Args[0]
	noMode.Args = []string{"-test.run=^$"}
	noMode.InteractiveMode = ""
	badEnv := noMode.DeepCopy()
	badEnv.InteractiveMode = clientcmdapi.NeverExecInteractiveMode
	badEnv.Env = []clientcmdapi.ExecEnvVar{{Value: "missing name"}}
	for _, tc := range []struct {
		name   string
		config rest.Config
	}{
		{"missing username", rest.Config{Password: "dummy"}},
		{"empty CA", rest.Config{TLSClientConfig: rest.TLSClientConfig{CAFile: emptyCA}}},
		{"exec without interactive mode", rest.Config{ExecProvider: noMode}},
		{"exec without environment variable name", rest.Config{ExecProvider: badEnv}},
		{"exec with missing key", rest.Config{
			TLSClientConfig: rest.TLSClientConfig{CertData: []byte("dummy")}, ExecProvider: provider,
		}},
		{"exec with missing certificate", rest.Config{
			TLSClientConfig: rest.TLSClientConfig{KeyData: []byte("dummy")}, ExecProvider: provider,
		}},
		{"missing key", rest.Config{TLSClientConfig: rest.TLSClientConfig{CertData: []byte("dummy")}}},
		{"missing certificate", rest.Config{TLSClientConfig: rest.TLSClientConfig{KeyData: []byte("dummy")}}},
		{"token directory", rest.Config{BearerTokenFile: filepath.Dir(path)}},
		{"bad token file", rest.Config{BearerTokenFile: path}},
		{"bad token file with fallback", rest.Config{BearerToken: "initial", BearerTokenFile: path}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _, _ := sampleOptions()
			tc.config.Host = server.URL
			o.Config, o.ClusterInventory, o.Kubernetes = &tc.config, nil, nil
			hits.Store(0)
			rs, err := RunAll(t.Context(), o)
			if err == nil || len(rs) != 0 || hits.Load() != 0 {
				t.Fatalf("invalid client settings reached observation: %v, reports=%d", err, len(rs))
			}
			for _, file := range []string{tc.config.CAFile, tc.config.BearerTokenFile} {
				if file != "" && !strings.Contains(err.Error(), filepath.Base(file)) {
					t.Fatalf("missing failing file name: %v", err)
				}
			}
			if tc.config.ExecProvider == noMode && !strings.Contains(err.Error(), "ExecProvider") {
				t.Fatalf("missing exec configuration location: %v", err)
			}
		})
	}
	t.Run("missing exec command", func(t *testing.T) {
		o, _, _ := sampleOptions()
		provider.InstallHint = "install the test plugin"
		o.Config = &rest.Config{Host: server.URL, ExecProvider: provider}
		o.ClusterInventory, o.Kubernetes = nil, nil
		if rs, err := RunAll(t.Context(), o); len(rs) != 0 || hits.Load() != 0 || err == nil ||
			!strings.Contains(err.Error(), provider.InstallHint) {
			t.Fatalf("expected the plugin installation hint before observation: %v", err)
		}
	})
	// With a static token client-go never invokes the plugin.
	o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	o.Config = &rest.Config{
		Host: server.URL, Transport: server.Client().Transport, BearerToken: "static", ExecProvider: provider,
	}
	o.ClusterInventory, o.Kubernetes = nil, nil
	if _, err := Run(t.Context(), o); err != nil || hits.Load() == 0 {
		t.Fatalf("unused plugin prevented static authentication: %v", err)
	}
}

func TestUnitInvalidClientCredentialsPreserveReports(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()
	config := `apiVersion: v1
kind: Config
current-context: local
contexts:
- name: local
  context: {cluster: hub, user: observer}
clusters:
- name: hub
  cluster: {server: "` + server.URL + `", insecure-skip-tls-verify: true}
users:
- name: observer
  user: {%s}
`
	for _, credentials := range []string{
		"exec: {apiVersion: client.authentication.k8s.io/v1, command: ./absent, interactiveMode: Never}",
		"client-certificate: client.crt, client-key: client.key",
		"client-key: missing.key",
		"client-key-data: a2V5",
		"client-certificate: client.crt",
		"client-certificate-data: Y2VydA==",
		"password: dummy",
		"token: '   '",
		"token: \"value\\n\"",
		"tokenFile: blank",
		"tokenFile: multiline",
		"token: fallback, tokenFile: multiline",
		"token: \"value\\n\", tokenFile: valid",
	} {
		for _, mode := range []string{"explicit-path", "context", "environment"} {
			t.Run(mode+"/"+credentials, func(t *testing.T) {
				dir := t.TempDir()
				hits.Store(0)
				for name, contents := range map[string]string{
					testKubeconfig: fmt.Sprintf(config, credentials),
					"client.crt":   "invalid",
					"client.key":   "invalid",
					"blank":        "\n",
					"valid":        "valid\n",
					"multiline":    "one\ntwo\n",
					"report.yaml":  "original",
				} {
					if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0600); err != nil {
						t.Fatal(err)
					}
				}
				path := filepath.Join(dir, testKubeconfig)
				args := []string{"-test.run=^TestConformance$", "--namespace=" + testInventory,
					"--report-dir=" + dir, "--report-format=yaml"}
				switch mode {
				case "explicit-path":
					args = append(args, "--kubeconfig="+path)
				case "context":
					args = append(args, "--context=local")
				}
				cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
				cmd.Env = append(os.Environ(), "KUBECONFIG="+path, "KUBERNETES_SERVICE_HOST=", "KUBERNETES_SERVICE_PORT=")
				out, err := cmd.CombinedOutput()
				data, readErr := os.ReadFile(filepath.Join(dir, "report.yaml"))
				if err == nil || readErr != nil || string(data) != "original" || hits.Load() != 0 ||
					!bytes.Contains(out, []byte("no reports written")) {
					t.Fatalf("invalid client credentials started observation: %v, requests=%d, output=%s", err, hits.Load(), out)
				}
			})
		}
	}
}

func TestUnitExplicitConnectionCannotUseFallbackServer(t *testing.T) {
	var fallbackHits, targetHits atomic.Int32
	server := func(hits *atomic.Int32) *httptest.Server {
		return observationServer(t, func(http.ResponseWriter, *http.Request) bool {
			hits.Add(1)
			return false
		})
	}
	fallback, target := server(&fallbackHits), server(&targetHits)
	const current = "current-context: selected\n"
	config := `apiVersion: v1
kind: Config
contexts:
- name: selected
  context: {cluster: hub}
clusters:
- name: hub
  cluster: {server: "` + target.URL + `"}
`
	valid := current + config
	withUser := strings.Replace(valid, "cluster: hub}", "cluster: hub, user: observer}", 1)
	implicitServer := strings.Replace(withUser, target.URL, "", 1)
	withProxy := func(address string) string {
		// Only the proxy should receive requests, never the origin.
		origin := strings.Replace(valid, target.URL, fallback.URL, 1)
		return strings.Replace(origin, "{server:", "{proxy-url: '"+address+"', server:", 1)
	}
	badProxy := withProxy("ftp://user:dummy-password@proxy")
	for _, tc := range []struct {
		name, contents, context string
		useEnv, valid           bool
	}{
		{"empty file", "", "", false, false},
		{"no current context", config, "", false, false},
		{"missing context", valid, "missing", false, false},
		{"missing cluster", strings.Replace(valid, "cluster: hub", "cluster: absent", 1), "", false, false},
		{"missing user", withUser, "", false, false},
		{"HTTP with valid token", withUser +
			"users:\n- name: observer\n  user: {token: dummy}\n", "", false, false},
		{"HTTP with invalid token", withUser +
			"users:\n- name: observer\n  user: {token: \"one\\ntwo\"}\n", "", false, false},
		{"implicit missing user", withUser, "", true, false},
		{"implicit missing cluster", strings.Replace(valid, "cluster: hub", "cluster: absent", 1), "", true, false},
		{"HTTP default with token file", implicitServer +
			"users:\n- name: observer\n  user: {tokenFile: missing}\n", "", true, false},
		{"HTTP default with token", implicitServer +
			"users:\n- name: observer\n  user: {token: dummy}\n", "", true, false},
		{"empty server", strings.Replace(valid, target.URL, "", 1), "", false, false},
		{"missing host", strings.Replace(valid, target.URL, "https://:443", 1), "", false, false},
		{"double slash", strings.Replace(valid, target.URL, target.URL+"//", 1), "", false, false},
		{"escaped slash", strings.Replace(valid, target.URL, target.URL+"/a%2Fb", 1), "", false, false},
		{"mixed escapes", strings.Replace(valid, target.URL, target.URL+"/東京%2F東", 1), "", false, false},
		{"server query", strings.Replace(valid, target.URL, target.URL+"?cluster=west", 1), "", false, false},
		{"server fragment", strings.Replace(valid, target.URL, target.URL+"#west", 1), "", true, false},
		{"prefix and query", strings.Replace(valid, target.URL, target.URL+"/west?cluster=west", 1), "", false, false},
		{"invalid port", strings.Replace(valid, target.URL, "http://127.0.0.1:65536", 1), "", false, false},
		{"double port", strings.Replace(valid, target.URL, target.URL+":443", 1), "", false, false},
		{"invalid proxy", withProxy("http://:8080"), "", false, false},
		{"proxy path", withProxy(target.URL + "/gateway/east"), "", false, false},
		{"proxy query", withProxy(target.URL + "/?region=east"), "selected", true, false},
		{"proxy fragment", withProxy(target.URL + "#east"), "", true, false},
		{"proxy escaped slash", withProxy(target.URL + "/%2F"), "", false, false},
		{"proxy root", withProxy(target.URL + "/"), "", false, true},
		{"proxy without path", withProxy(target.URL), "", true, true},
		{"unsupported proxy scheme", badProxy, "", false, false},
		{"default config proxy scheme", badProxy, "", true, false},
		{"duplicate clusters", badProxy + "- name: hub\n  cluster: {}\n", "", false, false},
		{"duplicate users",
			valid + "users:\n- name: u\n  user: {token: dummy-password}\n- name: u\n  user: {}\n", "", true, false},
		{"unnamed cluster without context", strings.Replace(strings.TrimPrefix(badProxy, current),
			"name: hub", "name: ''", 1), "", true, false},
		{"zero port", strings.Replace(valid, target.URL, "http://127.0.0.1:0", 1), "", false, false},
		{"context only without server", strings.Replace(config, target.URL, "", 1), "selected", true, false},
		{"bare host with CA", strings.Replace(strings.Replace(valid, "http://", "", 1),
			"{server:", "{certificate-authority-data: Y2E=, server:", 1), "", false, false},
		{"bare host with insecure TLS", strings.Replace(strings.Replace(valid, "http://", "", 1),
			"{server:", "{insecure-skip-tls-verify: true, server:", 1), "", false, false},
		{"HTTP with TLS name", strings.Replace(valid, "{server:", "{tls-server-name: hub, server:", 1), "", true, false},
		{"bare host and port", strings.Replace(valid, "http://", "", 1), "", false, true},
		{"current context", valid, "", false, true},
		{"override context", config, "selected", false, true},
		{"context only", config, "selected", true, true},
		{"implicit connection", valid, "", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path, report := filepath.Join(dir, testKubeconfig), filepath.Join(dir, "report.yaml")
			if err := os.WriteFile(path, []byte(tc.contents), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(report, []byte("previous"), 0600); err != nil {
				t.Fatal(err)
			}
			args := []string{"-test.run=^TestConformance$", "--namespace=" + testInventory,
				"--cluster-manager=" + testManager, "--report-dir=" + dir, "--report-format=yaml", "--timeout=5s"}
			if !tc.useEnv {
				args = append(args, "--kubeconfig="+path)
			}
			if tc.context != "" {
				args = append(args, "--context="+tc.context)
			}
			// client-go reads KUBERNETES_MASTER during package initialization.
			cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
			cmd.Env = append(os.Environ(), "HOME="+dir, "KUBECONFIG="+path, "KUBERNETES_MASTER="+fallback.URL,
				"KUBERNETES_SERVICE_HOST=", "KUBERNETES_SERVICE_PORT=")
			out, err := cmd.CombinedOutput()
			if bytes.Contains(out, []byte("dummy-password")) {
				t.Fatal("kubeconfig credentials appeared in the test output")
			}
			if tc.name == "invalid port" && (!bytes.Contains(out, []byte("hub")) ||
				!bytes.Contains(out, []byte("selected")) || bytes.Contains(out, []byte("127.0.0.1:65536"))) {
				t.Fatalf("expected context and cluster instead of the server URL: %s", out)
			}
			got, readErr := os.ReadFile(report)
			hits, other := targetHits.Swap(0), fallbackHits.Swap(0)
			if readErr != nil || other != 0 || (err == nil) != tc.valid ||
				(!tc.valid && !bytes.Contains(out, []byte("no reports written"))) ||
				(hits > 0) != tc.valid || (string(got) != "previous") != tc.valid {
				t.Fatalf("target=%d fallback=%d exit=%v read=%v output=%s", hits, other, err, readErr, out)
			}
		})
	}
}
