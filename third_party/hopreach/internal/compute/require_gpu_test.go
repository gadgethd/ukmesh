package compute

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hopreach/internal/gpujob"
	"hopreach/internal/propagation"
)

// brokerStub returns a broker whose /gpu/submit answers the first `closed`
// calls with a bridge-style 503 (night window closed) and then succeeds.
func brokerStub(t *testing.T, closed int32, retryAfter int) (*httptest.Server, *int32) {
	t.Helper()
	var calls int32
	const imageWidth, imageHeight = 4, 2
	payload := gpujob.Float32ToBytesLE(make([]float32, imageWidth*imageHeight))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/gpu/submit" {
			http.NotFound(w, r)
			return
		}
		if atomic.AddInt32(&calls, 1) <= closed {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":               "night window closed or nightly GPU budget spent; retry at the next window",
				"retry_after_seconds": retryAfter,
			})
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(payload)
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

func policyEngine(srv *httptest.Server, requireGPU bool, maxWait time.Duration) *Engine {
	e := New()
	e.SetRemote(strings.TrimPrefix(srv.URL, "http://"), "")
	e.SetRemotePolicy(requireGPU, maxWait)
	return e
}

func runPolicyPass(e *Engine) ([]float32, error) {
	return e.remoteMarginsWithPolicy(
		stubGrid(11),
		[]propagation.Site{{Lat: 54.5, Lon: -1.2}},
		propagation.Bounds{South: 54, North: 55, West: -2, East: -1},
		4, 2, 40, propagation.Params{}, nil,
	)
}

// A closed night window must be waited out and the SAME pass retried on the
// GPU — never handed to the CPU.
func TestRequireGPUWaitsOutClosedWindowThenUsesGPU(t *testing.T) {
	srv, calls := brokerStub(t, 2, 1)
	e := policyEngine(srv, true, time.Minute)

	margins, err := runPolicyPass(e)
	if err != nil {
		t.Fatalf("expected the pass to survive the closed window, got %v", err)
	}
	if len(margins) != 8 {
		t.Fatalf("expected 8 margin values, got %d", len(margins))
	}
	if got := atomic.LoadInt32(calls); got != 3 {
		t.Fatalf("expected 2 refusals + 1 dispatch, got %d submit calls", got)
	}
}

// When the next window is further away than the wait budget, the pass parks
// with ErrRemoteParked (exit 3 upstream) instead of computing locally.
func TestRequireGPUParkWhenWindowBeyondWaitBudget(t *testing.T) {
	srv, _ := brokerStub(t, 1<<30, 3600)
	e := policyEngine(srv, true, time.Second)

	start := time.Now()
	_, err := runPolicyPass(e)
	if !errors.Is(err, ErrRemoteParked) {
		t.Fatalf("expected ErrRemoteParked, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("park should not have slept, took %s", elapsed)
	}
}

// Deployments that do not set require_gpu keep the old contract: the broker
// refusal is surfaced to the caller, which then decides about CPU fallback.
func TestRemoteUnavailableWithoutRequireGPUIsSurfaced(t *testing.T) {
	srv, calls := brokerStub(t, 1<<30, 3600)
	e := policyEngine(srv, false, time.Minute)

	_, err := runPolicyPass(e)
	var unavailable *RemoteUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("expected RemoteUnavailableError, got %v", err)
	}
	if got := atomic.LoadInt32(calls); got != 1 {
		t.Fatalf("expected a single attempt without require_gpu, got %d", got)
	}
}

// A hard job failure is not retried for hours; it parks immediately so the
// operator sees it rather than a silent CPU pass.
func TestRequireGPUParksOnHardRemoteFailure(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "worker crashed mid-tile"})
	}))
	t.Cleanup(srv.Close)

	e := policyEngine(srv, true, time.Hour)
	_, err := runPolicyPass(e)
	if !errors.Is(err, ErrRemoteParked) {
		t.Fatalf("expected ErrRemoteParked, got %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("hard failures must not be retried, got %d attempts", got)
	}
}
