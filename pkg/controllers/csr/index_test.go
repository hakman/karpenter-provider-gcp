/*
Copyright 2026 The Karpenter GCP Authors.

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

package csr

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	certv1 "k8s.io/api/certificates/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

var nodeClaimKind = schema.GroupVersionKind{Group: "karpenter.sh", Version: "v1", Kind: "NodeClaim"}

// listWatchAPI serves the list and watch endpoint of one resource from memory, in
// the JSON wire format of the API server. It is the only fake in these tests: the
// manager, its informer cache with the field index, and its client are real.
type listWatchAPI struct {
	kind schema.GroupVersionKind

	mu      sync.Mutex
	objects map[string]json.RawMessage
	events  []json.RawMessage // events[i] moved the resource version from i+1 to i+2
	changed chan struct{}     // closed when an event is added
}

func newListWatchAPI(kind schema.GroupVersionKind) *listWatchAPI {
	return &listWatchAPI{kind: kind, objects: map[string]json.RawMessage{}, changed: make(chan struct{})}
}

// set creates or replaces a NodeClaim and sends the watch event.
func (a *listWatchAPI) set(t *testing.T, claim karpv1.NodeClaim) {
	a.mu.Lock()
	defer a.mu.Unlock()
	claim.APIVersion, claim.Kind = a.kind.GroupVersion().String(), a.kind.Kind
	claim.UID = types.UID("uid-" + claim.Name)
	claim.ResourceVersion = strconv.Itoa(len(a.events) + 2)
	object, err := json.Marshal(claim)
	require.NoError(t, err)
	eventType := "ADDED"
	if _, ok := a.objects[claim.Name]; ok {
		eventType = "MODIFIED"
	}
	a.objects[claim.Name] = object
	a.events = append(a.events, json.RawMessage(fmt.Sprintf(`{"type":%q,"object":%s}`, eventType, object)))
	close(a.changed)
	a.changed = make(chan struct{})
}

func (a *listWatchAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	w.Header().Set("Content-Type", "application/json")
	a.mu.Lock()
	version := len(a.events) + 1
	var current []json.RawMessage
	for _, object := range a.objects {
		current = append(current, object)
	}
	a.mu.Unlock()

	if query.Get("watch") != "true" {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"kind": a.kind.Kind + "List", "apiVersion": a.kind.GroupVersion().String(),
			"metadata": map[string]string{"resourceVersion": strconv.Itoa(version)},
			"items":    append([]json.RawMessage{}, current...),
		})
		return
	}

	sent := version - 1
	if query.Get("sendInitialEvents") == "true" {
		// Streaming list: the current objects, then a bookmark that ends them.
		for _, object := range current {
			fmt.Fprintf(w, `{"type":"ADDED","object":%s}`+"\n", object)
		}
		fmt.Fprintf(w, `{"type":"BOOKMARK","object":{"kind":%q,"apiVersion":%q,"metadata":{"resourceVersion":"%d","annotations":{"k8s.io/initial-events-end":"true"}}}}`+"\n",
			a.kind.Kind, a.kind.GroupVersion().String(), version)
	} else if from, err := strconv.Atoi(query.Get("resourceVersion")); err == nil && from > 0 {
		sent = from - 1
	}
	for {
		a.mu.Lock()
		pending, changed := a.events[sent:], a.changed
		a.mu.Unlock()
		for _, event := range pending {
			fmt.Fprintf(w, "%s\n", event)
			sent++
		}
		w.(http.Flusher).Flush()
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		}
	}
}

// startRegisteredManager registers the controller in a manager that reads the API
// of cfg, starts it, and returns the controller once the NodeClaim cache synced.
// Register adds the index, and the controller reads through the manager's client.
func startRegisteredManager(t *testing.T, cfg *rest.Config) (*Controller, client.Client) {
	mgr, err := manager.New(cfg, manager.Options{
		Logger:  logr.Discard(),
		Metrics: metricsserver.Options{BindAddress: "0"},
		// Controller names are unique per process; this lets the tests register it again.
		Controller: config.Controller{SkipNameValidation: new(true)},
		MapperProvider: func(*rest.Config, *http.Client) (meta.RESTMapper, error) {
			mapper := meta.NewDefaultRESTMapper(nil)
			mapper.Add(nodeClaimKind, meta.RESTScopeRoot)
			mapper.Add(certv1.SchemeGroupVersion.WithKind("CertificateSigningRequest"), meta.RESTScopeRoot)
			return mapper, nil
		},
	})
	require.NoError(t, err)
	controller := NewController(nil, nil, nil)
	require.NoError(t, controller.Register(t.Context(), mgr))

	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-stopped)
	})
	require.True(t, mgr.GetCache().WaitForCacheSync(ctx))
	return controller, mgr.GetClient()
}

func claimNames(claims []karpv1.NodeClaim) []string {
	names := []string{}
	for i := range claims {
		names = append(names, claims[i].Name)
	}
	return names
}

// The index Register adds and the query in nodeClaimsForNode must select, on the
// manager's informer cache, the claims the batch controller selected from a full
// list: those whose provider ID names the node.
func TestNodeClaimIndexSelectsWhatTheFullListDid(t *testing.T) {
	api := newListWatchAPI(nodeClaimKind)
	mux := http.NewServeMux()
	mux.Handle("/apis/karpenter.sh/v1/nodeclaims", api)
	mux.Handle("/apis/certificates.k8s.io/v1/certificatesigningrequests", newListWatchAPI(certv1.SchemeGroupVersion.WithKind("CertificateSigningRequest")))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	withProviderID := func(name, providerID string) karpv1.NodeClaim {
		nc := launchedNodeClaim(name, "unused", 42)
		nc.Status.ProviderID = providerID
		return nc
	}
	foreign := launchedNodeClaim("a-foreign", "karpenter-a", 42)
	foreign.Spec.NodeClassRef.Group = "example.com"
	late := withProviderID("late", "")

	// Two claims exist before the cache starts; the others arrive as watch events.
	api.set(t, launchedNodeClaim("a", "karpenter-a", 42))
	api.set(t, withProviderID("empty", ""))
	controller, reads := startRegisteredManager(t, &rest.Config{Host: server.URL})
	for _, claim := range []karpv1.NodeClaim{
		foreign,
		launchedNodeClaim("b", "karpenter-b", 42),
		registeredNodeClaim("c", "karpenter-c", 42),
		withProviderID("other-zone-format", "gce://my-project/karpenter-a"),
		withProviderID("other-provider", "aws:///us-east-1a/karpenter-a"),
		late,
	} {
		api.set(t, claim)
	}

	listAll := func() []karpv1.NodeClaim {
		var all karpv1.NodeClaimList
		require.NoError(t, reads.List(t.Context(), &all))
		return all.Items
	}
	require.Eventually(t, func() bool { return len(listAll()) == 8 }, 10*time.Second, 10*time.Millisecond)

	// requireSameSelection compares the index with the full list for one node name
	// and returns the names the index selected.
	requireSameSelection := func(nodeName string) []string {
		all := listAll()
		var want []karpv1.NodeClaim
		for i := range all {
			if _, _, instanceName := parseProviderID(all[i].Status.ProviderID); instanceName == nodeName {
				want = append(want, all[i])
			}
		}
		got, err := controller.nodeClaimsForNode(t.Context(), nodeName)
		require.NoError(t, err)
		require.ElementsMatch(t, claimNames(want), claimNames(got), nodeName)

		// The two selections the controller makes agree on the full list and the index.
		subject := kubeletClientSubject{nodeName: nodeName}
		require.Equal(t, claimNames(sliceOf(findBootstrapNodeClaim(subject, all))), claimNames(sliceOf(findBootstrapNodeClaim(subject, got))), nodeName)
		groups := sets.New(nodesGroup)
		require.Equal(t, validateRenewal(subject, groups, all) == nil, validateRenewal(subject, groups, got) == nil, nodeName)
		return claimNames(got)
	}

	require.ElementsMatch(t, []string{"a", "a-foreign"}, requireSameSelection("karpenter-a"), "provider IDs that do not parse are not selected by name")
	require.Equal(t, []string{"b"}, requireSameSelection("karpenter-b"))
	require.Equal(t, []string{"c"}, requireSameSelection("karpenter-c"))
	require.Empty(t, requireSameSelection("karpenter-none"))
	require.Empty(t, requireSameSelection("karpenter-late"))
	// Claims without a usable provider ID share the empty key, which no request can ask for.
	require.ElementsMatch(t, []string{"empty", "late", "other-zone-format", "other-provider"}, requireSameSelection(""))

	bootstrap := findBootstrapNodeClaim(kubeletClientSubject{nodeName: "karpenter-a"}, mustClaims(t, controller, "karpenter-a"))
	require.NotNil(t, bootstrap)
	require.Equal(t, "a", bootstrap.Name, "the unmanaged claim with the same instance name is not selected")
	require.NoError(t, validateRenewal(kubeletClientSubject{nodeName: "karpenter-c"}, sets.New(nodesGroup), mustClaims(t, controller, "karpenter-c")))

	// A provider ID that is set after the claim was created moves the claim in the index.
	late.Status.ProviderID = "gce://my-project/us-central1-a/karpenter-late"
	api.set(t, late)
	require.Eventually(t, func() bool {
		return len(mustClaims(t, controller, "karpenter-late")) == 1
	}, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"late"}, requireSameSelection("karpenter-late"))
	require.ElementsMatch(t, []string{"empty", "other-zone-format", "other-provider"}, requireSameSelection(""))

	// The query returns copies: a write to one does not reach the cache.
	copies := mustClaims(t, controller, "karpenter-b")
	copies[0].StatusConditions().SetTrue(karpv1.ConditionTypeRegistered)
	copies[0].Annotations["changed"] = "true"
	again := mustClaims(t, controller, "karpenter-b")
	require.NotContains(t, again[0].Annotations, "changed")
	require.False(t, again[0].StatusConditions().Get(karpv1.ConditionTypeRegistered).IsTrue())
}

func sliceOf(claim *karpv1.NodeClaim) []karpv1.NodeClaim {
	if claim == nil {
		return nil
	}
	return []karpv1.NodeClaim{*claim}
}

func mustClaims(t *testing.T, controller *Controller, nodeName string) []karpv1.NodeClaim {
	claims, err := controller.nodeClaimsForNode(t.Context(), nodeName)
	require.NoError(t, err)
	return claims
}
