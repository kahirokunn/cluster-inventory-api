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
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"unicode"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	cpclient "sigs.k8s.io/cluster-inventory-api/client/clientset/versioned"
)

const httpsScheme = "https"

// Reject connection settings that would be ignored by an injected client or REST config.
func validateConnectionOptions(o Options) error {
	if o.kubeconfigFlag.invalid && strings.TrimSpace(o.Kubeconfig) == "" {
		return errors.New("empty, ambiguous or unreadable --kubeconfig: register flags before parsing")
	}
	hasSelection := o.Context != "" || o.Kubeconfig != "" && o.Kubeconfig != o.kubeconfigFlag.inherited
	if o.Kubernetes != nil && o.ClusterInventory != nil && (hasSelection || o.Config != nil) {
		return errors.New("omit --kubeconfig, --context and Options.Config when supplying both clients")
	}
	if hasSelection && o.Config != nil {
		return errors.New("cannot combine --kubeconfig or --context with Options.Config")
	}
	return nil
}

// Check the selected user's original credentials before client-go merges
// token sources or drops an incomplete key. Check the selected proxy here
// as well, since client-go validation errors can include its full URL.
type validatedKubeconfigLoader struct {
	*clientcmd.ClientConfigLoadingRules
	contextName string
}

func (l validatedKubeconfigLoader) Load() (*clientcmdapi.Config, error) {
	raw, err := l.ClientConfigLoadingRules.Load()
	if err != nil {
		return nil, kubeconfigLoadError(err, l.GetLoadingPrecedence())
	}
	name := l.contextName
	if name == "" {
		name = raw.CurrentContext
	}
	explicit := l.ExplicitPath != "" || l.contextName != ""
	if explicit && name == "" {
		return nil, clientcmd.ErrNoContext
	}
	// Without a matching context, client-go still validates the cluster
	// stored under the empty name, if the kubeconfig defines one.
	clusterName, user := "", ""
	if selected := raw.Contexts[name]; selected != nil {
		clusterName, user = selected.Cluster, selected.AuthInfo
	} else if name != "" {
		return nil, fmt.Errorf("context %q does not exist", name)
	}
	cluster := raw.Clusters[clusterName]
	if (clusterName != "" && cluster == nil) || (explicit && clusterName == "") {
		return nil, fmt.Errorf("context %q has no matching cluster %q", name, clusterName)
	}
	server := ""
	if cluster != nil {
		server = cluster.Server
	}
	// Validate before clientcmd can remove URL components from a path prefix.
	if !explicit && server == "" {
		server = clientcmd.ClusterDefaults.Server
	}
	if !validServerAddress(server) {
		return nil, fmt.Errorf("invalid server for cluster %q in context %q: %s", clusterName, name, serverAddressHint)
	}
	auth := raw.AuthInfos[user]
	if user != "" && auth == nil {
		return nil, fmt.Errorf("user %q for context %q does not exist", user, name)
	}
	if auth != nil {
		if err := validateKubeconfigUser(auth, server); err != nil {
			return nil, fmt.Errorf("user %q in context %q: %w", user, name, err)
		}
	}
	if cluster == nil || cluster.ProxyURL == "" {
		return raw, nil
	}
	u, err := url.Parse(cluster.ProxyURL)
	if err != nil || !validURLHost(u) || (u.Scheme != "http" && u.Scheme != httpsScheme && u.Scheme != "socks5") {
		return nil, fmt.Errorf("invalid proxy address for cluster %q in context %q", clusterName, name)
	}
	return raw, nil
}

// client-go formats per-file errors as strings, sometimes including the
// entire list of clusters or users. Keep file system errors for known paths
// but omit the contents of decoding errors.
func kubeconfigLoadError(err error, paths []string) error {
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		return pathErr
	}
	if failures, ok := err.(interface{ Errors() []error }); ok {
		for _, failure := range failures.Errors() {
			for _, path := range paths {
				detail, found := strings.CutPrefix(failure.Error(), "error loading config file \""+path+"\": ")
				if !found {
					continue
				}
				if strings.HasPrefix(detail, "open "+path+": ") || strings.HasPrefix(detail, "read "+path+": ") {
					return fmt.Errorf("cannot read kubeconfig: %s", detail)
				}
				return fmt.Errorf("cannot decode kubeconfig %q: check syntax and duplicate names", path)
			}
		}
	}
	return fmt.Errorf("cannot load kubeconfig from %q: check access, syntax and duplicate names", paths)
}

func loadKubeconfig(o Options) (*rest.Config, error) {
	rules := validatedKubeconfigLoader{clientcmd.NewDefaultClientConfigLoadingRules(), o.Context}
	if o.Kubeconfig == "" && o.Context == "" {
		overrides := &clientcmd.ConfigOverrides{ClusterDefaults: clientcmd.ClusterDefaults}
		return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
	}

	// An explicit selection must resolve on its own. Deferred loading can
	// substitute the default server or in-cluster credentials for missing data.
	rules.ExplicitPath = o.Kubeconfig
	raw, err := rules.Load()
	if err != nil {
		return nil, err
	}
	return clientcmd.NewNonInteractiveClientConfig(*raw, o.Context, &clientcmd.ConfigOverrides{}, rules).ClientConfig()
}

func validateKubeconfigUser(auth *clientcmdapi.AuthInfo, server string) error {
	hasCert := auth.ClientCertificate != "" || len(auth.ClientCertificateData) != 0
	hasKey := auth.ClientKey != "" || len(auth.ClientKeyData) != 0
	if err := validateCredentialPairs(hasCert, hasKey, auth.Username, auth.Password); err != nil {
		return err
	}
	if auth.Token != "" && !validBearerToken(auth.Token) {
		return errors.New("invalid bearer token")
	}
	// Without an inline token, clientcmd reads the file while building
	// the REST config. Reject streams before that first read.
	if auth.Token == "" && auth.TokenFile != "" {
		if err := requireRegularTokenFile(auth.TokenFile); err != nil {
			return err
		}
	}
	// clientcmd omits authentication over plain HTTP.
	hasCredentials := hasCert || auth.Username != "" || auth.Token != "" || auth.TokenFile != "" ||
		auth.Exec != nil || auth.AuthProvider != nil
	if hasCredentials && !rest.IsConfigTransportTLS(rest.Config{Host: server}) {
		return errors.New("kubeconfig credentials require HTTPS")
	}
	return nil
}

func validateCredentialPairs(hasCert, hasKey bool, username, password string) error {
	if hasCert != hasKey {
		return errors.New("provide both a client certificate and key")
	}
	if password != "" && username == "" {
		return errors.New("password authentication requires a username")
	}
	return nil
}

func validBearerToken(token string) bool {
	return token != "" && !strings.ContainsFunc(token, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	})
}

func requireRegularTokenFile(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("expected a regular token file")
	}
	return nil
}

// client-go prefers a refreshed file token even when an inline token
// was supplied. Check the initial file without disabling later rotation.
func readTokenFile(path string) (string, error) {
	if err := requireRegularTokenFile(path); err != nil {
		return "", err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	raw := string(data)
	if !validBearerToken(strings.TrimSpace(raw)) {
		return "", errors.New("expected one non-empty bearer token in token file")
	}
	return raw, nil
}

// Validate on the private client config before starting observations.
// File reads share the setup deadline and leave client-go rotation enabled.
func prepareClientCredentials(cfg *rest.Config) error {
	// An exec plugin can provide its own pair, but it cannot complete
	// a partially configured static pair.
	hasCert := cfg.CertFile != "" || len(cfg.CertData) != 0
	hasKey := cfg.KeyFile != "" || len(cfg.KeyData) != 0
	if err := validateCredentialPairs(hasCert, hasKey, cfg.Username, cfg.Password); err != nil {
		return err
	}
	hasCredentials := hasCert || cfg.Username != "" || cfg.BearerToken != "" || cfg.BearerTokenFile != "" ||
		cfg.ExecProvider != nil || cfg.AuthProvider != nil
	if hasCredentials && !rest.IsConfigTransportTLS(*cfg) {
		return errors.New("client credentials require HTTPS")
	}
	if path := cfg.BearerTokenFile; path != "" {
		raw, err := readTokenFile(path)
		if err != nil {
			return fmt.Errorf("validate token file: %w", err)
		}
		// client-go copies the file verbatim. A previously loaded config
		// can still contain the old line after the file rotates.
		if cfg.BearerToken == raw {
			cfg.BearerToken = strings.TrimSpace(raw)
		} else if line, ok := strings.CutSuffix(cfg.BearerToken, "\n"); ok {
			cfg.BearerToken = strings.TrimSuffix(line, "\r")
			if cfg.BearerToken == "" {
				return errors.New("invalid empty bearer token")
			}
		}
	}
	if cfg.BearerToken != "" && !validBearerToken(cfg.BearerToken) {
		return errors.New("invalid bearer token: expected a single non-empty token without whitespace")
	}
	// When both credentials come from files, client-go defers parsing
	// for rotation. Validate the initial pair without disabling reloads.
	if cfg.CertFile != "" && cfg.KeyFile != "" &&
		len(cfg.CertData) == 0 && len(cfg.KeyData) == 0 {
		if _, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile); err != nil {
			return fmt.Errorf("load client certificate and key: %w", err)
		}
	}
	return nil
}

const serverAddressHint = "expected a host, host:port or HTTP(S) URL with a valid port, " +
	"a canonical path prefix and no query or fragment"

func validServerAddress(host string) bool {
	// client-go builds its own query and HTTP never sends fragments.
	if strings.ContainsAny(host, "?#") {
		return false
	}
	if !strings.Contains(host, "://") {
		// client-go also accepts a bare host or host:port.
		host = strings.TrimSuffix(host, "/")
		if strings.ContainsAny(host, "/@") {
			return false
		}
		host = "https://" + host
	}
	u, ok := parseHTTPURL(host)
	if !ok || strings.Contains(u.Path, "//") || u.User != nil && u.Scheme != httpsScheme {
		return false
	}
	if u.Path == "" || u.Path == "/" {
		return true
	}
	// client-go joins request paths to the decoded prefix. Reject paths
	// that would change on the wire, such as /clusters/east%2Fwest.
	escaped := u.EscapedPath()
	if u.RawPath != "" && escaped != u.RawPath {
		// With literal spaces or Unicode, EscapedPath rebuilds the path
		// from decoded bytes, losing escapes like %2F. Escape the raw
		// text instead, retaining the original percent escapes.
		raw := url.URL{Path: u.RawPath}
		escaped = strings.ReplaceAll(raw.EscapedPath(), "%25", "%")
	}
	prefix := url.URL{Path: path.Clean(u.Path)}
	return prefix.EscapedPath() == strings.TrimSuffix(escaped, "/")
}

func connect(ctx context.Context, o Options) (Options, error) {
	if o.Kubernetes != nil && o.ClusterInventory != nil {
		return o, nil
	}
	cfg := o.Config
	var err error
	if cfg == nil {
		cfg, err = awaitClientCall(ctx, func() (*rest.Config, error) { return loadKubeconfig(o) })
		if err != nil {
			if cause := observationContextError(ctx, err); cause != nil {
				err = cause
			}
			return o, fmt.Errorf("load kubeconfig: %w", err)
		}
	}
	// Validate the original address. client-go treats "https:/" as a
	// bare host named "https" and substitutes localhost for an empty host.
	if !validServerAddress(cfg.Host) {
		if o.Config != nil {
			return o, errors.New("Options.Config.Host: " + serverAddressHint)
		}
		return o, errors.New("default kubeconfig: " + serverAddressHint)
	}
	clientConfig := *cfg
	clientConfig.ExecProvider = cfg.ExecProvider.DeepCopy()
	clientConfig.AuthProvider = cfg.AuthProvider.DeepCopy()
	clientConfig.Timeout = o.Timeout
	if clientConfig.UserAgent == "" {
		clientConfig.UserAgent = rest.DefaultKubernetesUserAgent()
	}
	// client-go skips the exec plugin when static credentials take precedence.
	useExec := clientConfig.ExecProvider != nil && clientConfig.Username == "" &&
		clientConfig.BearerToken == "" && clientConfig.BearerTokenFile == "" &&
		clientConfig.CertFile == "" && len(clientConfig.CertData) == 0
	needsCredentials := useExec || clientConfig.AuthProvider != nil || clientConfig.BearerTokenFile != ""
	if needsCredentials {
		// client-go adds its credential wrappers outside this transport.
		clientConfig.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return authenticatedTransport{RoundTripper: rt, refreshOnUnauthorized: useExec}
		})
	}
	client, err := awaitClientCall(ctx, func() (*http.Client, error) {
		if err := prepareClientCredentials(&clientConfig); err != nil {
			return nil, err
		}
		if useExec {
			// A direct rest.Config bypasses kubeconfig validation. Apply
			// client-go's exec checks before looking up the command.
			plugin := clientConfig.ExecProvider
			if err := clientcmd.Validate(clientcmdapi.Config{
				AuthInfos: map[string]*clientcmdapi.AuthInfo{"Options.Config.ExecProvider": {Exec: plugin}},
			}); err != nil {
				return nil, err
			}
			// client-go cleans the command before running it.
			if _, err := exec.LookPath(filepath.Clean(plugin.Command)); err != nil {
				if plugin.InstallHint != "" {
					err = fmt.Errorf("%w\n%s", err, plugin.InstallHint)
				}
				return nil, fmt.Errorf("resolve credential plugin: %w", err)
			}
		}
		return rest.HTTPClientFor(&clientConfig)
	})
	if err != nil {
		if cause := observationContextError(ctx, err); cause != nil {
			err = cause
		}
		return o, fmt.Errorf("initialize HTTP client: %w", err)
	}
	if needsCredentials {
		client.Transport = observationTransport{client.Transport}
	}
	if o.Kubernetes == nil {
		o.Kubernetes, err = kubernetes.NewForConfigAndClient(&clientConfig, client)
		if err != nil {
			return o, err
		}
	}
	if o.ClusterInventory == nil {
		o.ClusterInventory, err = cpclient.NewForConfigAndClient(&clientConfig, client)
		if err != nil {
			return o, err
		}
	}
	return o, nil
}

type credentialWaitKey struct{}

// Once authentication completes, let the HTTP transport handle cancellation.
// A caller can cancel after reading a response but before returning it.
// Only exec authentication waits for a credential refresh after a 401.
type authenticatedTransport struct {
	http.RoundTripper
	refreshOnUnauthorized bool
}

func (t authenticatedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	waiting, ok := ctx.Value(credentialWaitKey{}).(chan *http.Response)
	if !ok {
		return t.RoundTripper.RoundTrip(req)
	}
	select {
	case waiting <- nil:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	resp, err := t.RoundTripper.RoundTrip(req)
	if t.refreshOnUnauthorized && err == nil && resp != nil && resp.StatusCode == http.StatusUnauthorized {
		// The exec wrapper needs the status to trigger its refresh. Hand the
		// actual response to the caller, which owns the body even if the
		// refresh outlives the request.
		status := *resp
		status.Header = resp.Header.Clone()
		status.Body = http.NoBody
		waiting <- resp
		return &status, nil
	}
	return resp, err
}

// Read the 401 body while the exec plugin refreshes credentials. Waiting
// before reading can discard a body delivered separately from the headers.
type unauthorizedBody struct {
	io.ReadCloser
	ctx       context.Context
	refreshed <-chan struct{}
}

func (b unauthorizedBody) Close() error {
	err := b.ReadCloser.Close()
	// Let client-go finish refreshing credentials before the next request.
	select {
	case <-b.refreshed:
	case <-b.ctx.Done():
	}
	return err
}

// A credential plugin can block before the request reaches the network.
// Stop waiting at the request deadline even if the plugin ignores cancellation.
type observationTransport struct{ http.RoundTripper }

func (t observationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Observations only issue bodyless GETs. Give authentication its own
	// copy of the headers because it may add credentials after we return.
	waiting := make(chan *http.Response)
	request := req.Clone(context.WithValue(ctx, credentialWaitKey{}, waiting))
	type result struct {
		response *http.Response
		err      error
	}
	done := make(chan result)
	abandoned := make(chan struct{})
	defer close(abandoned)
	refreshed := make(chan struct{})
	go func() {
		defer close(refreshed)
		resp, err := t.RoundTripper.RoundTrip(request)
		select {
		case done <- result{resp, err}:
		case <-abandoned:
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
		}
	}()
	canceled := ctx.Done()
	for {
		select {
		case r := <-done:
			return r.response, r.err
		case <-canceled:
			return nil, ctx.Err()
		case rejected := <-waiting:
			if rejected == nil {
				// Credentials are ready. Let the transport finish its request.
				canceled = nil
				continue
			}
			if rejected.Body == nil {
				rejected.Body = http.NoBody
			}
			rejected.Body = unauthorizedBody{rejected.Body, ctx, refreshed}
			return rejected, nil
		}
	}
}

// Loading configuration, initializing transports and discovery methods lack
// a context parameter. They can finish after the caller stops waiting.
func awaitClientCall[T any](ctx context.Context, observe func() (T, error)) (T, error) {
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
		// A context-free call can return after cancellation. Do not let
		// the order in which the waiter runs turn a late error into evidence.
		if ctx.Err() == nil {
			done <- result{value: value, err: err}
		}
	}()
	select {
	case <-ctx.Done():
		// A result already delivered to the buffer is still an observation.
		select {
		case r := <-done:
			return r.value, r.err
		default:
			return zero, ctx.Err()
		}
	case r := <-done:
		return r.value, r.err
	}
}
