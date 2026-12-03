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
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	certv1 "k8s.io/api/certificates/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/instance"
)

// These tests run the registered controller in a real controller-runtime manager,
// with its work queue and a real informer, on the fake clock of testing/synctest.
// Only the API is fake.

// csrListWatch is the CSR list and watch endpoint of the API server. The test
// sends watch events through the embedded watcher.
type csrListWatch struct{ *watch.FakeWatcher }

func (csrListWatch) List(metav1.ListOptions) (runtime.Object, error) {
	return &certv1.CertificateSigningRequestList{}, nil
}

func (w csrListWatch) Watch(metav1.ListOptions) (watch.Interface, error) { return w, nil }

func (csrListWatch) IsWatchListSemanticsUnSupported() bool { return true }

// csrCache is a manager cache that holds one real CSR informer.
type csrCache struct {
	cache.Cache
	informer toolscache.SharedIndexInformer
}

func (c *csrCache) GetInformer(context.Context, client.Object, ...cache.InformerGetOption) (cache.Informer, error) {
	return c.informer, nil
}

func (c *csrCache) IndexField(context.Context, client.Object, string, client.IndexerFunc) error {
	return nil
}

func (c *csrCache) Start(ctx context.Context) error {
	c.informer.RunWithContext(ctx)
	return nil
}

func (c *csrCache) WaitForCacheSync(ctx context.Context) bool {
	return toolscache.WaitForCacheSync(ctx.Done(), c.informer.HasSynced)
}

// queueClient is the manager client. The controller reads one CSR for each
// request the work queue delivers, so the reads are the deliveries.
type queueClient struct {
	client.Client
	mu         sync.Mutex
	requests   map[string]*certv1.CertificateSigningRequest
	claims     []karpv1.NodeClaim
	deliveries []time.Time
}

func (c *queueClient) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deliveries = append(c.deliveries, time.Now())
	request, ok := c.requests[key.Name]
	if !ok {
		return apierrors.NewNotFound(certv1.Resource("certificatesigningrequests"), key.Name)
	}
	request.DeepCopyInto(obj.(*certv1.CertificateSigningRequest))
	return nil
}

// List serves the NodeClaim index: only the claims of the requested instance.
func (c *queueClient) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	options := &client.ListOptions{}
	options.ApplyOptions(opts)
	instanceName, ok := options.FieldSelector.RequiresExactMatch(instanceNameField)
	if !ok {
		return fmt.Errorf("NodeClaims must be listed by %s", instanceNameField)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.claims {
		if _, _, name := parseProviderID(c.claims[i].Status.ProviderID); name == instanceName {
			list.(*karpv1.NodeClaimList).Items = append(list.(*karpv1.NodeClaimList).Items, *c.claims[i].DeepCopy())
		}
	}
	return nil
}

// add stores a legacy bootstrap request for a node. With claim it also stores the
// launched NodeClaim, so that the request reaches the live VM lookup.
func (c *queueClient) add(t *testing.T, node string, claim bool) *certv1.CertificateSigningRequest {
	request := legacyCSR(legacyRequestPEM(t, func(r *x509.CertificateRequest) { r.Subject.CommonName = "system:node:" + node }))
	request.Name = "csr-" + node
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.requests == nil {
		c.requests = map[string]*certv1.CertificateSigningRequest{}
	}
	c.requests[request.Name] = request
	if claim {
		nc := launchedNodeClaim("claim-"+node, node, 42)
		nc.UID = types.UID("uid-" + node)
		c.claims = append(c.claims, nc)
	}
	return request
}

func (c *queueClient) remove(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.requests, name)
}

func (c *queueClient) deliveriesSince(start time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, d := range c.deliveries {
		if !d.Before(start) {
			n++
		}
	}
	return n
}

// lookups is a scripted live VM lookup that records when each node was looked up.
type lookups struct {
	mu     sync.Mutex
	answer func(ctx context.Context, node string) error
	at     map[string][]time.Time
}

func (l *lookups) GetIdentity(context.Context, string, string) (*instance.InstanceIdentity, error) {
	return nil, errors.New("not used")
}

// GetIncarnation answers "no such instance" unless the script fails the lookup,
// so a request is refused and stays pending without any Kubernetes write.
func (l *lookups) GetIncarnation(ctx context.Context, _, node string) (*instance.InstanceIncarnation, error) {
	l.mu.Lock()
	if l.at == nil {
		l.at = map[string][]time.Time{}
	}
	l.at[node] = append(l.at[node], time.Now())
	l.mu.Unlock()
	if l.answer == nil {
		return nil, nil
	}
	return nil, l.answer(ctx, node)
}

// since returns the offsets of a node's lookups from start.
func (l *lookups) since(node string, start time.Time) []time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []time.Duration
	for _, at := range l.at[node] {
		out = append(out, at.Sub(start))
	}
	return out
}

// startController runs the registered controller in a manager until the test
// ends. It must run in a synctest bubble: it waits on the fake clock.
func startController(t *testing.T, identity IdentityProvider, reads client.Client) csrListWatch {
	api := csrListWatch{watch.NewFake()}
	mgr, err := manager.New(&rest.Config{}, manager.Options{
		Logger:  logr.Discard(),
		Metrics: metricsserver.Options{BindAddress: "0"},
		// Controller names are unique per process; this lets the tests register it again.
		Controller: config.Controller{SkipNameValidation: new(true)},
		MapperProvider: func(*rest.Config, *http.Client) (meta.RESTMapper, error) {
			return meta.NewDefaultRESTMapper(nil), nil
		},
		NewCache: func(*rest.Config, cache.Options) (cache.Cache, error) {
			return &csrCache{informer: toolscache.NewSharedIndexInformer(api, &certv1.CertificateSigningRequest{}, 0, toolscache.Indexers{})}, nil
		},
		NewClient: func(*rest.Config, client.Options) (client.Client, error) { return reads, nil },
	})
	require.NoError(t, err)
	require.NoError(t, NewController(nil, identity, nil).Register(t.Context(), mgr))

	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-stopped)
	})
	// Let the controller start its watch, so that it sees the test's events.
	time.Sleep(time.Minute)
	return api
}

// A pending candidate is looked at every 30 seconds. A request that is deleted
// leaves nothing behind in the work queue, whatever the number of requests seen.
func TestRegisterStopsReconcilingDeletedCSRs(t *testing.T) {
	for _, n := range []int{0, 1, 10, 100, 1000} {
		synctest.Test(t, func(t *testing.T) {
			reads := &queueClient{}
			api := startController(t, &lookups{}, reads)
			// One request body for all: no NodeClaim exists for its node, so each
			// request is refused and requeued.
			pending := reads.add(t, "absent", false)
			reads.remove(pending.Name)
			var created []*certv1.CertificateSigningRequest
			for i := range n {
				request := pending.DeepCopy()
				request.Name = fmt.Sprintf("csr-%d", i)
				reads.mu.Lock()
				reads.requests[request.Name] = request
				reads.mu.Unlock()
				created = append(created, request)
				api.Add(request)
			}
			time.Sleep(15 * time.Second)
			start := time.Now()
			time.Sleep(5 * time.Minute)
			whilePending := reads.deliveriesSince(start)
			require.Equal(t, 10*n, whilePending, "each pending request is delivered every 30 seconds")

			for _, request := range created {
				reads.remove(request.Name)
				api.Delete(request)
			}
			time.Sleep(5 * time.Minute)
			start = time.Now()
			time.Sleep(5 * time.Minute)
			afterDelete := reads.deliveriesSince(start)
			require.Zero(t, afterDelete, "deleted requests are not delivered again")
			t.Logf("N=%d: %d deliveries per 30 s while pending, %d per 30 s after delete", n, whilePending/10, afterDelete/10)
		})
	}
}

// A decided request and a request for another signer are delivered once per event.
func TestRegisterDoesNotRequeueDecidedOrForeignCSRs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reads := &queueClient{}
		api := startController(t, &lookups{}, reads)
		denied := reads.add(t, "denied", true)
		denied.Status.Conditions = []certv1.CertificateSigningRequestCondition{{Type: certv1.CertificateDenied, Status: "True"}}
		foreign := reads.add(t, "foreign", true)
		foreign.Spec.SignerName = certv1.KubeletServingSignerName

		start := time.Now()
		api.Add(denied)
		api.Add(foreign)
		time.Sleep(5 * time.Minute)
		require.Equal(t, 2, reads.deliveriesSince(start))
	})
}

// A lookup that never answers holds one worker for 30 seconds. Other requests,
// also one that arrives later, get their lookup at once.
func TestRegisterStuckLookupDoesNotDelayOtherCSRs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reads := &queueClient{}
		vm := &lookups{answer: func(ctx context.Context, node string) error {
			if node == "stuck" {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}}
		api := startController(t, vm, reads)

		start := time.Now()
		api.Add(reads.add(t, "stuck", true))
		api.Add(reads.add(t, "same-time", true))
		time.Sleep(time.Second)
		api.Add(reads.add(t, "late", true))
		time.Sleep(3 * time.Minute)

		for node, want := range map[string]time.Duration{"stuck": 0, "same-time": 0, "late": time.Second} {
			at := vm.since(node, start)
			t.Logf("%-9s lookups at %v", node, at)
			require.Equal(t, want, at[0], node)
		}
		// The stuck request times out after 30 s and is then retried with its own backoff.
		require.Equal(t, 30*time.Second+100*time.Millisecond, vm.since("stuck", start)[1])
		// The others keep their 30 second period.
		require.Equal(t, 30*time.Second, vm.since("same-time", start)[1])
	})
}

// Compute fails for one request for a while. That request is retried with its own
// backoff, which is at most one minute, and an unrelated request keeps its period.
func TestRegisterBacksOffOnlyTheFailingCSR(t *testing.T) {
	for _, outage := range []time.Duration{30 * time.Second, 2 * time.Minute, 10 * time.Minute, time.Hour} {
		synctest.Test(t, func(t *testing.T) {
			reads := &queueClient{}
			var start time.Time
			vm := &lookups{answer: func(_ context.Context, node string) error {
				if node == "failing" && time.Since(start) < outage {
					return errors.New("compute unavailable")
				}
				return nil
			}}
			api := startController(t, vm, reads)

			start = time.Now()
			api.Add(reads.add(t, "failing", true))
			api.Add(reads.add(t, "healthy", true))
			time.Sleep(outage + 10*time.Minute)

			failing, healthy := vm.since("failing", start), vm.since("healthy", start)
			var firstTen int
			var recovery, maxGap time.Duration
			for i, at := range failing {
				if at <= 10*time.Second {
					firstTen++
				}
				if at >= outage && recovery == 0 {
					recovery = at - outage
				}
				if i > 0 && at < outage+time.Minute {
					maxGap = max(maxGap, at-failing[i-1])
				}
			}
			t.Logf("outage %s: failing request: %d lookups in the first 10 s, longest gap %s, first good lookup %s after recovery; first lookups %v",
				outage, firstTen, maxGap, recovery, failing[:min(len(failing), 12)])
			t.Logf("outage %s: healthy request: %d lookups, first %v", outage, len(healthy), healthy[:min(len(healthy), 4)])

			require.Equal(t, 7, firstTen)
			require.LessOrEqual(t, maxGap, time.Minute)
			require.LessOrEqual(t, recovery, time.Minute)
			for i, at := range healthy {
				require.Equal(t, time.Duration(i)*30*time.Second, at, "the healthy request keeps its 30 second period")
			}
		})
	}
}

// 100 requests arrive together and each lookup takes 450 ms.
func TestRegisterVerifiesPendingCSRsConcurrently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reads := &queueClient{}
		var mu sync.Mutex
		var last time.Time
		active, peak := 0, 0
		vm := &lookups{answer: func(context.Context, string) error {
			mu.Lock()
			active++
			peak = max(peak, active)
			mu.Unlock()
			time.Sleep(450 * time.Millisecond)
			mu.Lock()
			active--
			last = time.Now()
			mu.Unlock()
			return nil
		}}
		api := startController(t, vm, reads)

		var requests []*certv1.CertificateSigningRequest
		for i := range 100 {
			requests = append(requests, reads.add(t, fmt.Sprintf("node-%d", i), true))
		}
		start := time.Now()
		for _, request := range requests {
			api.Add(request)
		}
		time.Sleep(20 * time.Second)

		mu.Lock()
		defer mu.Unlock()
		t.Logf("100 requests verified in %s with at most %d lookups at a time", last.Sub(start), peak)
		require.Equal(t, 10, peak)
		require.Equal(t, 4500*time.Millisecond, last.Sub(start))
	})
}
