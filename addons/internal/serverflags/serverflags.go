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

// Package serverflags holds the command-line flags that every program of this
// module offers for its metrics endpoint and for the TLS settings of its
// servers.
package serverflags

import (
	"crypto/tls"
	"flag"

	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// Options holds the values of the flags. Register the flags with BindFlags
// and read the settings after the flags are parsed.
type Options struct {
	// metricsAddr is the address that the metrics endpoint binds to.
	metricsAddr string
	// secureMetrics serves the metrics over HTTPS and requires authorization.
	secureMetrics bool
	// enableHTTP2 allows HTTP/2 on the servers of the program.
	enableHTTP2 bool
}

// BindFlags registers --metrics-bind-address, --metrics-secure and
// --enable-http2 on the flag set. servers names the servers that
// --enable-http2 applies to, for example "metrics server". It completes the
// help text of the flag.
func (o *Options) BindFlags(flags *flag.FlagSet, servers string) {
	flags.StringVar(&o.metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flags.BoolVar(&o.secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flags.BoolVar(&o.enableHTTP2, "enable-http2", false, "If set, HTTP/2 will be enabled for the "+servers+".")
}

// TLSOptions returns the TLS settings for the servers of the program. HTTP/2
// is disabled by default because of the Stream Cancellation and Rapid Reset
// CVEs. See GHSA-qppj-fm5r-hxr3 and GHSA-4374-p667-p6c8.
func (o *Options) TLSOptions() []func(*tls.Config) {
	if o.enableHTTP2 {
		return nil
	}
	return []func(*tls.Config){func(config *tls.Config) { config.NextProtos = []string{"http/1.1"} }}
}

// MetricsOptions returns the options of the metrics server. A secure endpoint
// requires a token that is authorized to read the metrics.
func (o *Options) MetricsOptions() metricsserver.Options {
	options := metricsserver.Options{
		BindAddress:   o.metricsAddr,
		SecureServing: o.secureMetrics,
		TLSOpts:       o.TLSOptions(),
	}
	if o.secureMetrics {
		options.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	return options
}
