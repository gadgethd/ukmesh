package compute

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"hopreach/internal/demgrid"
	"hopreach/internal/gpujob"
	"hopreach/internal/propagation"
)

// defaultMaxGPUWait bounds how long a pass waits for GPU eligibility when
// the config doesn't say — six hours covers a night-window gap without
// leaving a parked run hanging indefinitely.
const defaultMaxGPUWait = 6 * time.Hour

// ErrRemoteParked marks a run that stopped because the remote GPU was not
// available within its wait budget. main maps it to exit code 3 ("parked,
// resume next slot") so it isn't mistaken for a real failure.
var ErrRemoteParked = errors.New("remote GPU unavailable; run parked")

// RemoteUnavailableError is a broker "not now" — night window closed,
// nightly GPU budget spent, queue full, or no worker connected — as opposed
// to a genuine job failure. When gpu.remote.require_gpu is set the engine
// waits RetryAfter and resubmits instead of falling back to the CPU.
type RemoteUnavailableError struct {
	Reason     string
	RetryAfter time.Duration
}

func (e *RemoteUnavailableError) Error() string { return e.Reason }

// remoteConfigured reports whether a broker address was configured at all —
// if not, Margins skips the remote branch entirely rather than making a
// doomed HTTP call to nothing on every single pass.
func (e *Engine) remoteConfigured() bool {
	return e.brokerAddr != ""
}

// remoteAvailable additionally confirms a worker is actually connected right
// now — used by Available (and hence the per-tier GPU-gating check), which
// needs to know before committing to a whole pass, not just after a submit
// attempt already failed.
func (e *Engine) remoteAvailable() bool {
	connected, _ := e.remoteStatus()
	return connected
}

// remoteStatus queries the broker's /gpu/status once, returning whether a
// worker is connected and (if so) its self-reported available memory (see
// gpujob.Hello) — split out from remoteAvailable so MarginsChunked's
// chunk-budget auto-sizing can get both in one round trip instead of two.
// AvailableBytes is 0 if no worker is connected or the connected one
// predates Hello (unknown, not "zero RAM").
func (e *Engine) remoteStatus() (connected bool, availableBytes uint64) {
	if !e.remoteConfigured() {
		return false, 0
	}
	resp, err := http.Get(fmt.Sprintf("http://%s/gpu/status", e.brokerAddr))
	if err != nil {
		return false, 0
	}
	defer resp.Body.Close()
	var status struct {
		WorkerConnected bool   `json:"worker_connected"`
		AvailableBytes  uint64 `json:"available_bytes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		return false, 0
	}
	return status.WorkerConnected, status.AvailableBytes
}

func (e *Engine) nextJobID() string {
	e.jobMu.Lock()
	defer e.jobMu.Unlock()
	e.jobSeq++
	return fmt.Sprintf("job-%d-%d", time.Now().UnixNano(), e.jobSeq)
}

// remoteProgressPollInterval is how often marginsRemote polls
// /gpu/progress while its one /gpu/submit call is still outstanding —
// frequent enough to feel live in the UI, infrequent enough that polling
// itself is never a meaningful cost next to an actual coverage pass.
const remoteProgressPollInterval = 500 * time.Millisecond

// marginsRemote submits one whole coverage pass to the broker and blocks
// until the result arrives (or the broker's own job timeout fires and it
// responds with an error). The elevation grid itself is never sent — only
// bounds, sites, and propagation parameters; the worker fetches/caches its
// own DEM tiles from e.demTileURLBase, since a low-powered VPS likely also
// means a modest-bandwidth link not worth spending on shipping a multi-GB
// grid.
//
// The actual submit call still only completes once, in one HTTP round
// trip — but while it's outstanding, this polls the broker's separately
// tracked per-job progress (fed by Progress frames the worker sends over
// its WebSocket connection as gpucompute.ComputeMargins' own dispatch loop
// reports rows done) so progressFn sees real incremental updates instead
// of just an opening 0/total and a closing total/total either side of one
// long silent wait.
func (e *Engine) marginsRemote(grid *demgrid.Grid, sites []propagation.Site, bounds propagation.Bounds, imageWidth, imageHeight int, rangeKm float64, p propagation.Params, progressFn func(done, total int)) ([]float32, error) {
	job := gpujob.Job{
		ID:             e.nextJobID(),
		Sites:          sites,
		Bounds:         bounds,
		DemBounds:      padBounds(bounds, rangeKm),
		ImageWidth:     imageWidth,
		ImageHeight:    imageHeight,
		RangeKm:        rangeKm,
		Propagation:    p,
		DemZoom:        grid.Zoom,
		DemTileURLBase: e.demTileURLBase,
	}
	body, err := json.Marshal(job)
	if err != nil {
		return nil, fmt.Errorf("remote GPU: encoding job: %w", err)
	}

	if progressFn != nil {
		progressFn(0, imageHeight)
	}

	type submitOutcome struct {
		data []byte
		err  error
	}
	outcomeCh := make(chan submitOutcome, 1)
	go func() {
		data, err := e.submitRemoteJob(body, imageWidth, imageHeight)
		outcomeCh <- submitOutcome{data: data, err: err}
	}()

	ticker := time.NewTicker(remoteProgressPollInterval)
	defer ticker.Stop()
	for {
		select {
		case outcome := <-outcomeCh:
			if outcome.err != nil {
				return nil, outcome.err
			}
			margins := gpujob.BytesToFloat32LE(outcome.data)
			if progressFn != nil {
				progressFn(imageHeight, imageHeight)
			}
			return margins, nil
		case <-ticker.C:
			if progressFn == nil {
				continue
			}
			if done, total := e.pollRemoteProgress(job.ID); total > 0 {
				progressFn(done, total)
			}
		}
	}
}

// remoteMarginsWithPolicy runs marginsRemote under the engine's GPU policy.
// With gpu.remote.require_gpu set, a broker that answers "not now" (503 +
// retry_after_seconds: night window closed, nightly budget spent, no worker)
// is waited out and resubmitted; if the next eligible slot is beyond the
// wait budget the pass returns ErrRemoteParked so the run stops with its
// checkpoints intact instead of falling back to the CPU. With require_gpu
// unset this is a plain one-shot call, preserving the old fallback
// behaviour for every other deployment.
func (e *Engine) remoteMarginsWithPolicy(grid *demgrid.Grid, sites []propagation.Site, bounds propagation.Bounds, imageWidth, imageHeight int, rangeKm float64, p propagation.Params, progressFn func(done, total int)) ([]float32, error) {
	deadline := time.Now().Add(e.maxGPUWait)
	for {
		margins, err := e.marginsRemote(grid, sites, bounds, imageWidth, imageHeight, rangeKm, p, progressFn)
		if err == nil {
			return margins, nil
		}
		if !e.requireGPU {
			return nil, err
		}
		var unavailable *RemoteUnavailableError
		if !errors.As(err, &unavailable) {
			// A deterministic job failure, not "not now" — retrying it for
			// hours would only hide a real problem.
			return nil, fmt.Errorf("%w: %v", ErrRemoteParked, err)
		}
		if time.Now().Add(unavailable.RetryAfter).After(deadline) {
			return nil, fmt.Errorf("%w: %v (GPU next eligible in %s)", ErrRemoteParked, err, unavailable.RetryAfter.Round(time.Second))
		}
		log.Printf("coverage: remote GPU not dispatching yet (%v); waiting %s for the next GPU slot — CPU fallback disabled by gpu.remote.require_gpu",
			err, unavailable.RetryAfter.Round(time.Second))
		time.Sleep(unavailable.RetryAfter)
	}
}

// submitRemoteJob does the actual blocking POST /gpu/submit call —
// factored out of marginsRemote so that function can run it in a goroutine
// and poll progress concurrently while it's outstanding.
func (e *Engine) submitRemoteJob(body []byte, imageWidth, imageHeight int) ([]byte, error) {
	resp, err := http.Post(fmt.Sprintf("http://%s/gpu/submit", e.brokerAddr), "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("remote GPU: submitting job: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		var errResp struct {
			Error             string `json:"error"`
			RetryAfterSeconds int    `json:"retry_after_seconds"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&errResp)
		msg := errResp.Error
		if msg == "" {
			msg = fmt.Sprintf("broker returned status %d", resp.StatusCode)
		}
		if resp.StatusCode == http.StatusServiceUnavailable {
			after := time.Duration(errResp.RetryAfterSeconds) * time.Second
			if after <= 0 {
				after = 60 * time.Second
			}
			return nil, &RemoteUnavailableError{Reason: "remote GPU: " + msg, RetryAfter: after}
		}
		return nil, fmt.Errorf("remote GPU: %s", msg)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("remote GPU: reading result: %w", err)
	}
	if len(data) != imageWidth*imageHeight*4 {
		return nil, fmt.Errorf("remote GPU: result size %d doesn't match expected %d", len(data), imageWidth*imageHeight*4)
	}
	return data, nil
}

// pollRemoteProgress is a best-effort read of the broker's tracked
// progress for jobID — any failure (network hiccup, broker briefly
// unreachable) just means this poll contributes no update, never an error
// that could disrupt the real submit/result flow above.
func (e *Engine) pollRemoteProgress(jobID string) (done, total int) {
	resp, err := http.Get(fmt.Sprintf("http://%s/gpu/progress?id=%s", e.brokerAddr, jobID))
	if err != nil {
		return 0, 0
	}
	defer resp.Body.Close()
	var p struct{ Done, Total int }
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		return 0, 0
	}
	return p.Done, p.Total
}
