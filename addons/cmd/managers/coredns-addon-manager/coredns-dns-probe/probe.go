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

package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"slices"
	"time"
)

// listenAddress is the address of the probe endpoint. The readiness probe of
// the CoreDNS Deployment targets this port.
const listenAddress = ":18080"

// serve answers readiness requests for the CoreDNS instance in the same Pod.
// It queries the local instance directly, so that an older, healthy endpoint
// behind kube-dns cannot mask a broken replacement.
func serve(domain string) error {
	expected := net.ParseIP(os.Getenv("KUBERNETES_SERVICE_HOST"))
	if expected == nil {
		return errors.New("DNS probe requires the Kubernetes Service IP in KUBERNETES_SERVICE_HOST")
	}
	server := http.Server{Addr: listenAddress, ReadHeaderTimeout: 3 * time.Second}
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		for _, network := range []string{"udp", "tcp"} {
			resolver := net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, "127.0.0.1:53")
			}}
			family := "ip4"
			if expected.To4() == nil {
				family = "ip6"
			}
			ips, err := resolver.LookupIP(ctx, family, "kubernetes.default.svc."+domain+".")
			if err != nil || !slices.ContainsFunc(ips, expected.Equal) {
				http.Error(w, "Kubernetes DNS check failed over "+network, http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	})
	return server.ListenAndServe()
}
