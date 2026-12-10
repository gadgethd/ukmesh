package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"hopreach/internal/analytics"
	"hopreach/internal/buildinfo"
	"hopreach/internal/calibration"
	"hopreach/internal/compute"
	"hopreach/internal/corescope"
	"hopreach/internal/coverage"
	"hopreach/internal/demgrid"
	"hopreach/internal/geo"
	"hopreach/internal/progress"
	"hopreach/internal/propagation"
	"hopreach/internal/sysinfo"
)

// selectRepeaters keeps nodes that have coordinates, fall within the
// configured region boundary, and (if cfg.requiredScope is set) are scoped
// to it.
func selectRepeaters(nodes []corescope.Node, region geo.Boundary, cfg appConfig) []corescope.Node {
	selected := make([]corescope.Node, 0, len(nodes))
	for _, n := range nodes {
		if n.Lat == nil || n.Lon == nil {
			continue
		}
		if !region.Contains(*n.Lat, *n.Lon) {
			continue
		}
		if cfg.requiredScope != "" {
			if n.DefaultScope == nil || strings.TrimPrefix(*n.DefaultScope, "#") != cfg.requiredScope {
				continue
			}
		}
		selected = append(selected, n)
	}
	return selected
}

// observeRepeaterScopes fetches CoreScope's full node directory, its list of
// real known region names, and a real window's worth of packet traffic,
// then resolves each of the given repeaters' real region(s) and whether
// each has been observed relaying unscoped traffic — see
// internal/corescope's FetchKnownRegionNames/FetchRegionParticipation doc
// comments for why this decodes each packet's own cryptographic transport
// code (MeshCore's actual region-scoping mechanism) rather than trusting
// each node's own (frequently absent) self-reported default_scope, or
// (an earlier, incorrect version of this feature) a packet's channel name,
// which is a related but distinct concept. A repeater can genuinely have
// more than one region enabled at once, so scopes returns every region
// with at least one confirmed observation, not just the single
// most-observed one — see corescope.ObservedScopes. Also returns the real,
// currently-known region name list itself (regardless of whether any
// repeater matched one) — the caller uses this to know which per-scope
// coverage rasters to generate, see the "computing_scope_coverage" block in
// run(). Errors are logged and treated as "no scope data available" rather
// than fatal: this is an enrichment nothing downstream depends on.
func observeRepeaterScopes(ctx context.Context, client *corescope.Client, selected []corescope.Node, windowHours float64) (scopes map[string][]string, unscopedCounts map[string]int, regionNames []string) {
	allNodes, err := client.FetchAllNodes(ctx)
	if err != nil {
		log.Printf("scope observation: fetching node directory failed, skipping: %v", err)
		return nil, nil, nil
	}
	regionNames, err = client.FetchKnownRegionNames(ctx)
	if err != nil {
		log.Printf("scope observation: fetching known region names failed, skipping: %v", err)
		return nil, nil, nil
	}
	since := time.Now().Add(-time.Duration(windowHours * float64(time.Hour)))
	participation, err := client.FetchRegionParticipation(ctx, since, allNodes, regionNames)
	if err != nil {
		log.Printf("scope observation: fetching region participation failed, skipping: %v", err)
		return nil, nil, regionNames
	}
	scopes = make(map[string][]string, len(selected))
	for _, n := range selected {
		observed := corescope.ObservedScopes(participation.Scoped[strings.ToLower(n.PublicKey)])
		if len(observed) > 0 {
			scopes[strings.ToLower(n.PublicKey)] = observed
		}
	}
	return scopes, participation.Unscoped, regionNames
}

// repeaterInScope reports whether n is a member of region scopeName, via
// either its observed scope set (real, cryptographically confirmed
// observations — see observeRepeaterScopes) or its own self-reported
// default_scope — the same union public/app.js's repeaterScopesOf uses
// client-side, so "which repeaters are in this scope" means the same thing
// in the per-scope coverage this generates as it does in the map's own
// scope-filter checkboxes and popups.
func repeaterInScope(n corescope.Node, scopeName string, observedScopes map[string][]string) bool {
	for _, s := range observedScopes[strings.ToLower(n.PublicKey)] {
		if s == scopeName {
			return true
		}
	}
	return n.DefaultScope != nil && *n.DefaultScope == scopeName
}

// scopeSlug turns a region name (e.g. "#ioi-admin") into a safe filename
// fragment ("ioi-admin") for coverage-scope-<slug>-*.png tiles.
func scopeSlug(name string) string {
	name = strings.TrimPrefix(name, "#")
	var b strings.Builder
	for _, r := range strings.ToLower(name) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteRune('-')
		}
	}
	return b.String()
}

// loadLocalGrid loads a small demgrid covering just the given points
// (padded slightly for bilinear interpolation neighbours), for one-off
// ground-elevation lookups at a specific point — e.g. Precision-zoom site
// heights. Deliberately not the same grid used for a coverage raster
// itself: that's now loaded in geographic bands by
// coverage.RasterSupersampledChunked instead, since a whole-region grid at
// the Precision tier's DEM zoom can run into several GB (see
// compute.Engine.MarginsChunked), while the handful of points this is
// called with cover a tiny fraction of that area.
func loadLocalGrid(points []coverage.Point, zoom int, cacheDir, tileURLBase string, client *http.Client) (*demgrid.Grid, error) {
	b := propagation.Bounds{South: points[0].Lat, North: points[0].Lat, West: points[0].Lon, East: points[0].Lon}
	for _, pt := range points[1:] {
		b.South = math.Min(b.South, pt.Lat)
		b.North = math.Max(b.North, pt.Lat)
		b.West = math.Min(b.West, pt.Lon)
		b.East = math.Max(b.East, pt.Lon)
	}
	const padDeg = 0.02 // a couple of km either side, enough for bilinear interpolation neighbours at any DEM zoom this project uses
	b.South -= padDeg
	b.North += padDeg
	b.West -= padDeg
	b.East += padDeg
	return demgrid.Load(demgrid.Bounds{South: b.South, North: b.North, West: b.West, East: b.East}, zoom, cacheDir, tileURLBase, client, nil)
}

// loadSiteGrounds resolves transmitter elevations in bounded geographic bins
// instead of loading one UK-wide DEM merely to sample a few thousand points.
// The returned slice is parallel to points.
func loadSiteGrounds(points []coverage.Point, zoom int, cacheDir, tileURLBase string, client *http.Client, progressFn func(done, total int)) ([]float64, error) {
	grounds := make([]float64, len(points))
	if len(points) == 0 {
		return grounds, nil
	}
	type siteBin struct {
		indices []int
		bounds  propagation.Bounds
	}
	const binDegrees = 0.5
	bins := make(map[[2]int]*siteBin)
	for i, point := range points {
		key := [2]int{int(math.Floor((point.Lat + 90) / binDegrees)), int(math.Floor((point.Lon + 180) / binDegrees))}
		bin := bins[key]
		if bin == nil {
			bin = &siteBin{bounds: propagation.Bounds{South: point.Lat, North: point.Lat, West: point.Lon, East: point.Lon}}
			bins[key] = bin
		}
		bin.indices = append(bin.indices, i)
		bin.bounds.South = math.Min(bin.bounds.South, point.Lat)
		bin.bounds.North = math.Max(bin.bounds.North, point.Lat)
		bin.bounds.West = math.Min(bin.bounds.West, point.Lon)
		bin.bounds.East = math.Max(bin.bounds.East, point.Lon)
	}
	done := 0
	for _, bin := range bins {
		const padDeg = 0.02
		b := bin.bounds
		b.South -= padDeg
		b.North += padDeg
		b.West -= padDeg
		b.East += padDeg
		grid, err := demgrid.Load(demgrid.Bounds{South: b.South, North: b.North, West: b.West, East: b.East}, zoom, cacheDir, tileURLBase, client, nil)
		if err != nil {
			return nil, err
		}
		for _, index := range bin.indices {
			grounds[index] = grid.At(points[index].Lat, points[index].Lon)
		}
		grid.Close()
		done++
		if progressFn != nil {
			progressFn(done, len(bins))
		}
	}
	return grounds, nil
}

// cleanStaleGridScratch removes any leftover demgrid mmap scratch files
// (see internal/demgrid's mmapFloat32) from a previous run that never
// reached grid.Close() — see its call site in run() for why this is
// always safe. Missing directory (nothing ever cached yet) or a file that
// won't remove for some other reason are both logged-and-ignored rather
// than failing the run: this is disk hygiene, not correctness.
func cleanStaleGridScratch(demCacheDir string) {
	dir := filepath.Join(demCacheDir, "grid-scratch")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		path := filepath.Join(dir, e.Name())
		if err := os.Remove(path); err != nil {
			log.Printf("coverage: could not remove stale grid-scratch file %s: %v", path, err)
		}
	}
}

// analyticsPath joins name onto the sibling "analytics" directory next to
// outputDir — the convention cmd/hopreach and cmd/hopreach-shareapi both
// use so they agree on where this data lives without a dedicated config
// field just for the path.
func analyticsPath(outputDir, name string) string {
	return filepath.Join(outputDir, "..", "analytics", name)
}

// recordCrashedRunIfAny checks for an InProgressMarker left over from a
// previous invocation of run() that never reached its own end — the
// process was killed (OOM, a manual kill, a host reboot) partway through,
// with no chance to run any Go-level cleanup, including the defer in run()
// that would otherwise have recorded that run's own RunRecord. Finding a
// leftover marker here (called right before this run writes its own) is
// what gives that otherwise-silent failure a RunRecord at all. Best-effort
// throughout: a missing/corrupt marker is simply not treated as a crash
// (the common case — most runs finish cleanly and clear their own
// marker), never fatal to this run.
func recordCrashedRunIfAny(runsPath, markerPath, progressPath string) {
	markers, err := analytics.ReadAll[analytics.InProgressMarker](markerPath)
	if err != nil {
		log.Printf("analytics: could not check %s for a crashed previous run: %v", markerPath, err)
		return
	}
	if len(markers) == 0 {
		return // no marker — the common, expected case (the previous run finished cleanly and cleared its own)
	}

	// progress.json's last-written stage is the best available clue for
	// *where* the previous run was when it died — best-effort, since a
	// sufficiently early crash (or one predating progress.json entirely)
	// leaves nothing useful here.
	lastStage := "unknown"
	if data, err := os.ReadFile(progressPath); err == nil {
		var p struct {
			Stage string `json:"stage"`
		}
		if json.Unmarshal(data, &p) == nil && p.Stage != "" {
			lastStage = p.Stage
		}
	}

	rec := analytics.RunRecord{
		StartedAt:  markers[0].StartedAt,
		FinishedAt: time.Now(),
		DurationS:  time.Since(markers[0].StartedAt).Seconds(),
		Success:    false,
		Error:      fmt.Sprintf("process did not complete (likely killed, e.g. OOM, or crashed) — last known stage: %s", lastStage),
	}
	if aerr := analytics.Append(runsPath, rec, 2000); aerr != nil {
		log.Printf("analytics: could not record crashed run: %v", aerr)
		return
	}
	log.Printf("analytics: recorded a crashed run (started %s, last known stage: %s)", markers[0].StartedAt.Format(time.RFC3339), lastStage)
}

// recordLocalHardwareInfo records this box's static specs (CPU model, total
// RAM, and — if engine picked up a usable local GPU during Setup — its
// adapter string) for the analytics page's hardware panel. Recorded once per
// run rather than continuously: hardware doesn't change underneath a live
// deployment, so the analytics endpoint just needs whatever was recorded
// most recently. Uses analytics.Append with maxLines=1 (rather than a plain
// overwrite) purely to reuse the existing tmp-then-rename-safe write path —
// only ever one entry is kept. Best-effort: failures are logged, never fatal
// to the run itself.
func recordLocalHardwareInfo(outputDir string, engine *compute.Engine) {
	info := analytics.HardwareInfo{Box: "website", GPUAdapter: engine.LocalAdapterID()}
	if v, err := sysinfo.CPUModel(); err == nil {
		info.CPUModel = v
	}
	if v, err := sysinfo.TotalMemoryBytes(); err == nil {
		info.TotalBytes = v
	}
	path := analyticsPath(outputDir, "hardware_website.jsonl")
	if err := analytics.Append(path, info, 1); err != nil {
		log.Printf("analytics: could not record hardware info: %v", err)
	}
}

const remoteParkedStage = "waiting_for_gpu"

func coverageFailure(err error) string {
	if errors.Is(err, compute.ErrRemoteParked) {
		return "Waiting for the remote GPU worker. Published tiles remain available."
	}
	return err.Error()
}

func remoteRunParked(outputDir string) bool {
	data, err := os.ReadFile(filepath.Join(outputDir, "progress.json"))
	var progress struct {
		Stage string `json:"stage"`
	}
	return err == nil && json.Unmarshal(data, &progress) == nil && progress.Stage == remoteParkedStage
}

func run(cfg appConfig) (err error) {
	if cfg.resumeRemote {
		if cfg.gpuMode != "remote" || !remoteRunParked(cfg.outputDir) {
			return nil
		}
		cfg.forceRecompute, cfg.scheduled = true, true
	}
	ctx := context.Background()
	startedAt := time.Now()
	var tierRecords []analytics.TierRecord
	didRun := false // set true only once past the "nothing to do yet" skip check — that path isn't a real run worth recording
	// Set once didRun becomes true (see below) — declared here so the
	// defer below (a closure, capturing these by reference) sees whatever
	// value they end up with, even though it's only assigned later.
	var runsPath, markerPath string

	// Records this run's outcome (success or failure, whichever return
	// path fired) to analytics/runs.jsonl — a defer with a named return so
	// every one of run()'s several early-return points is covered by one
	// recording site instead of needing its own. Best-effort: a failure to
	// record analytics is logged, never allowed to mask or replace the
	// real return error from run() itself. Also clears the in-progress
	// marker (see recordCrashedRunIfAny) — reaching this defer at all means
	// run() got to its own end one way or another, so there's nothing left
	// for a future run to treat as a crash.
	defer func() {
		if !didRun {
			return
		}
		rec := analytics.RunRecord{
			StartedAt:  startedAt,
			FinishedAt: time.Now(),
			DurationS:  time.Since(startedAt).Seconds(),
			Success:    err == nil,
			Version:    buildinfo.Version,
			Tiers:      tierRecords,
		}
		if err != nil {
			rec.Error = err.Error()
		}
		if aerr := analytics.Append(runsPath, rec, 2000); aerr != nil {
			log.Printf("analytics: could not record run history: %v", aerr)
		}
		if rerr := os.Remove(markerPath); rerr != nil && !os.IsNotExist(rerr) {
			log.Printf("analytics: could not clear in-progress marker: %v", rerr)
		}
	}()

	// Always safe here, even before deciding whether a real pass is due:
	// the cross-process lock (see lock.go, held by the caller for the
	// entirety of run()) guarantees only one run() is ever active at a
	// time, so nothing left in grid-scratch could still be in use by
	// another process. Left uncleaned, these accumulate — a crashed run
	// (OOM, kill, panic) never reaches grid.Close(), and a single
	// Precision-tier grid can be a gigabyte or more — silently filling the
	// host's disk over repeated crashes (confirmed in production: 13
	// orphaned files, 17GB total, from one night of debugging GPU
	// dispatch issues).
	cleanStaleGridScratch(cfg.demCacheDir)

	previous := readPreviousMeta(cfg.outputDir)
	if previous.GeneratedAt != "" && !previous.matchesProjectionNetwork(cfg.publicNetwork) {
		return fmt.Errorf("RF output belongs to another network; select this network's own output volume")
	}
	httpClient := &http.Client{Timeout: cfg.timeout}
	client := corescope.NewClient(cfg.apiURL, httpClient)
	client.PublicNetwork = cfg.publicNetwork
	var nodes []corescope.Node
	var visibilityGeneration int64
	reuseInputs := false
	if !cfg.forceRecompute {
		now := time.Now()
		slot, fixedDaily := mostRecentScheduledSlot(cfg.scheduleCron, now)
		last, ok := lastGeneratedAt(cfg.outputDir)
		if cfg.scheduled && fixedDaily {
			last, ok = lastCompletedAt(cfg.outputDir)
		}
		due := recomputeDue(cfg, last, ok, now)
		if !due && previous.VisibilityGeneration > 0 {
			// A published public raster becomes obsolete when the authority moves,
			// even if its regular recompute interval has not elapsed.
			var inputErr error
			nodes, visibilityGeneration, inputErr = client.FetchRepeaterInputs(ctx)
			reuseInputs = inputErr == nil && visibilityGeneration > 0
			due = reuseInputs && visibilityGeneration != previous.VisibilityGeneration
		}
		if !due {
			if cfg.scheduled && fixedDaily {
				log.Printf("coverage: run completed at %s, at or after scheduled slot %s — nothing to do", last.Format(time.RFC3339), slot.Format(time.RFC3339))
			} else {
				age := now.Sub(last)
				log.Printf("coverage: last run finished %s ago, younger than coverage.min_recompute_interval_hours=%.1fh — nothing to do (pass -force to override)", age.Round(time.Second), cfg.minRecomputeIntervalHours)
			}
			return nil
		}
	}
	engine := cfg.coverageEngine()
	workerErr := engine.RequireWorker()
	if cfg.resumeRemote && workerErr != nil {
		return nil // Keep the parked progress and avoid recording empty retry runs.
	}
	didRun = true
	runsPath = analyticsPath(cfg.outputDir, "runs.jsonl")
	markerPath = analyticsPath(cfg.outputDir, "in_progress.json")
	recordCrashedRunIfAny(runsPath, markerPath, filepath.Join(cfg.outputDir, "progress.json"))
	if merr := analytics.Append(markerPath, analytics.InProgressMarker{StartedAt: startedAt}, 1); merr != nil {
		log.Printf("analytics: could not write in-progress marker: %v", merr)
	}

	recordLocalHardwareInfo(cfg.outputDir, engine)

	if err := os.MkdirAll(cfg.outputDir, 0o755); err != nil {
		return fmt.Errorf("creating output dir: %w", err)
	}
	activeRunID := runID(previous)
	prog := progress.New(cfg.outputDir)
	prog.SetProjectionNetwork(cfg.publicNetwork)
	prog.SetRunID(activeRunID)
	engine.SetProgress(prog) // read by engine.Margins to report which backend is serving the current pass
	defer func() {
		if errors.Is(err, compute.ErrRemoteParked) {
			prog.Update(remoteParkedStage, 0, 1, coverageFailure(err))
		}
	}()
	if workerErr != nil {
		return workerErr
	}
	prog.Update("fetching_repeaters", 0, 1, "Fetching repeater list from CoreScope")

	boundaryCacheDir := filepath.Join(cfg.demCacheDir, "boundary")
	region, err := geo.LoadBoundary(cfg.regionBoundaryPath, cfg.regionBoundaryURL, boundaryCacheDir, httpClient)
	if err != nil {
		prog.Update("error", 0, 0, coverageFailure(err))
		return err
	}

	if !reuseInputs {
		nodes, visibilityGeneration, err = client.FetchRepeaterInputs(ctx)
		if err != nil {
			prog.Update("error", 0, 0, coverageFailure(err))
			return err
		}
	}

	prog.SetVisibilityGeneration(visibilityGeneration)
	selected := selectRepeaters(nodes, region, cfg)
	prog.Update("fetching_repeaters", 1, 1, fmt.Sprintf("%d repeaters in region", len(selected)))

	rangeKm := propagation.LinkBudgetMaxRangeKm(cfg.propagation)
	points := make([]coverage.Point, len(selected))
	for i, n := range selected {
		points[i] = coverage.Point{Lat: *n.Lat, Lon: *n.Lon}
	}
	bounds, haveBounds := coverage.RasterBounds(points, rangeKm)

	var sites []propagation.Site
	var calibratedSites []propagation.Site
	var calResults []calibration.Result
	var grid *demgrid.Grid

	if haveBounds {
		// The upstream whole-grid path remains available for non-progressive
		// deployments and position calibration. UK Mesh's production path needs
		// only bounded site-height bins here; each raster loads its own padded
		// geographic chunks later.
		needWholeStandardGrid := cfg.calibrationEnabled || (!engine.RemoteOnly() && (!cfg.coverageProgressive || cfg.scopeObservationEnabled))
		if needWholeStandardGrid {
			demBounds := demgrid.Bounds{South: bounds.South, North: bounds.North, West: bounds.West, East: bounds.East}
			grid, err = demgrid.Load(demBounds, cfg.demZoom, cfg.demCacheDir, cfg.demTileURLBase, httpClient, func(done, total int) {
				prog.Update("loading_terrain", done, total, fmt.Sprintf("Fetching elevation tiles (%d/%d)", done, total))
			})
			if err != nil {
				prog.Update("error", 0, 0, coverageFailure(err))
				return err
			}
			defer grid.Close()
		}

		sites = make([]propagation.Site, len(selected))
		var grounds []float64
		if grid == nil {
			prog.Update("loading_terrain", 0, 1, "Fetching transmitter elevation tiles")
			grounds, err = loadSiteGrounds(points, cfg.demZoom, cfg.demCacheDir, cfg.demTileURLBase, httpClient, func(done, total int) {
				prog.Update("loading_terrain", done, total, fmt.Sprintf("Fetching transmitter terrain (%d/%d)", done, total))
			})
			if err != nil {
				prog.Update("error", 0, 0, coverageFailure(err))
				return err
			}
		}
		for i, n := range selected {
			groundM := 0.0
			if grid != nil {
				groundM = grid.At(*n.Lat, *n.Lon)
			} else {
				groundM = grounds[i]
			}
			sites[i] = propagation.Site{
				Lat:       *n.Lat,
				Lon:       *n.Lon,
				GroundM:   groundM,
				TxHeightM: groundM + cfg.propagation.AntennaHeightM,
			}
		}

		// Calibration doesn't depend on any coverage raster — computed here,
		// ahead of every raster below, so repeaters.geojson/meta.json (see
		// after this block) can include calibrated positions and be written
		// well before the first coverage tile exists, rather than everyone
		// having to wait for the entire run just to see the repeater list.
		if cfg.calibrationEnabled {
			prog.Update("fetching_reach_data", 0, 1, "Fetching observed reach data from CoreScope")
			reachByPubkey := corescope.FetchAllReach(ctx, client, selected, cfg.calibration.ReachDays, func(done, total int) {
				prog.Update("fetching_reach_data", done, total, fmt.Sprintf("Fetching reach data (%d/%d)", done, total))
			})
			calResults = make([]calibration.Result, len(selected))
			calibratedSites = make([]propagation.Site, len(selected))
			for i, n := range selected {
				links := reachByPubkey[n.PublicKey]
				cr := calibration.Position(grid, cfg.propagation, cfg.calibration, *n.Lat, *n.Lon, links)
				calResults[i] = cr
				calibratedSites[i] = propagation.Site{
					Lat:       cr.Lat,
					Lon:       cr.Lon,
					GroundM:   cr.GroundM,
					TxHeightM: cr.GroundM + cfg.propagation.AntennaHeightM,
				}
			}
		}
	} else {
		sites = make([]propagation.Site, len(selected))
	}

	// Optional: real per-repeater region(s) and unscoped-relay observation,
	// decoded from each packet's own cryptographic transport code (see
	// internal/corescope's FetchRegionParticipation/ObservedScopes/
	// ObservedUnscoped doc comments) — a repeater can genuinely have more
	// than one region enabled at once, so this is a set per repeater, not
	// a single value. A failure here degrades gracefully — every repeater
	// just goes without observed_scopes/observed_unscoped, same as if the
	// feature were disabled — rather than failing the whole run over
	// what's fundamentally an enrichment, not something anything
	// downstream depends on.
	var observedScopes map[string][]string
	var observedUnscopedCounts map[string]int
	var knownRegionNames []string
	if cfg.scopeObservationEnabled {
		prog.Update("observing_scopes", 0, 1, "Observing repeater regions from CoreScope packet transport codes")
		observedScopes, observedUnscopedCounts, knownRegionNames = observeRepeaterScopes(ctx, client, selected, cfg.scopeObservationWindowHours)
		prog.Update("observing_scopes", 1, 1, fmt.Sprintf("Observed region(s) for %d/%d repeaters", len(observedScopes), len(selected)))
	}

	features := buildFeatures(selected, sites, calResults, observedScopes, observedUnscopedCounts, cfg.scopeObservationEnabled, cfg)
	fc := featureCollection{Type: "FeatureCollection", Features: features}

	counts := map[string]int{"active": 0, "degraded": 0, "silent": 0}
	for _, f := range features {
		status := f.Properties["status"].(string)
		counts[status]++
	}

	geoPath := filepath.Join(cfg.outputDir, "repeaters.geojson")
	if err := writeJSONFile(geoPath, fc); err != nil {
		prog.Update("error", 0, 0, coverageFailure(err))
		return fmt.Errorf("writing %s: %w", geoPath, err)
	}

	m := meta{
		ProjectionNetwork:     cfg.publicNetwork,
		VisibilityGeneration:  visibilityGeneration,
		GeneratedAt:           time.Now().UTC().Format(time.RFC3339),
		Source:                cfg.apiURL,
		Boundary:              cfg.regionBoundaryLabel,
		RequiredScope:         cfg.requiredScope,
		TotalRepeatersFetched: len(nodes),
		RepeatersInRegion:     len(features),
		Counts:                counts,
		Version:               buildinfo.Version,
		Run: &coverageRunInfo{
			ID:            activeRunID,
			StartedAt:     startedAt.UTC().Format(time.RFC3339),
			Model:         "HopReach canonical terrain-aware best-server coverage",
			SourceVersion: "v0.1.32+ukmesh (upstream 61efac0b4678f55496fe08f53eda0c79eb18655b)",
			Tiers: map[string]tierRunState{
				"standard":  {State: "pending"},
				"precision": {State: "pending"},
			},
		},
		// Seeded from whatever the last run wrote (nil on a genuine first
		// run) so meta.json keeps showing real, servable coverage for the
		// whole time this run is still computing its own — each tier below
		// only overwrites its own entry once it's actually ready, so a
		// tier this run skips (GPU-gated and unavailable, say) or hasn't
		// gotten to yet still shows its last known-good tiles instead of
		// briefly vanishing for anyone loading the page mid-run.
		Coverage:      previous.Coverage,
		ScopeCoverage: previous.ScopeCoverage,
		NodeCoverage:  previous.NodeCoverage,
	}
	// previousCoverage is nil on a genuine first run (or when the last
	// meta.json never got a coverage tier — e.g. an earlier run died before
	// its first writeTier). Every shouldComputeTier gate below dereferences
	// m.Coverage.<Tier>, so nil here was a guaranteed startup panic on
	// exactly the fresh-instance case (confirmed live: SIGSEGV at the
	// standard tier's gate, crash-looping the container's initial fetch).
	if m.Coverage == nil {
		m.Coverage = &coverageOutputs{}
	}
	if !cfg.calibrationEnabled {
		m.Coverage.Calibrated = nil
		m.Coverage.CalibratedPrecision = nil
	}
	if !previous.Complete && previous.Run != nil {
		for name, state := range previous.Run.Tiers {
			m.Run.Tiers[name] = state
		}
	}
	metaPath := filepath.Join(cfg.outputDir, "meta.json")
	updateRunTotals := func() {
		m.Run.CompletedTiles = 0
		m.Run.TotalTiles = 0
		for _, tier := range m.Run.Tiers {
			m.Run.CompletedTiles += tier.CompletedTiles
			m.Run.TotalTiles += tier.TotalTiles
		}
	}
	writeMeta := func() error {
		updateRunTotals()
		return writeJSONFile(metaPath, m)
	}
	// Written now so the repeater list and its calibration data show up
	// immediately, without waiting for any coverage tier — the tiers below
	// each rewrite this same file as soon as they're individually ready.
	if err := writeMeta(); err != nil {
		prog.Update("error", 0, 0, coverageFailure(err))
		return fmt.Errorf("writing %s: %w", metaPath, err)
	}

	// writeTier writes one tier's tiles, folds them into m.Coverage, and
	// immediately rewrites meta.json — so that tier becomes visible (the
	// frontend reloads meta.json on every progress-stage change, not just
	// once the whole run finishes) as soon as it's done, independent of
	// whichever tiers are still being computed after it.
	writeTier := func(baseName string, img *imageResult, note string, assign func(cm *coverageMeta)) error {
		if img == nil || img.raster == nil {
			return nil
		}
		tiles, err := coverage.WriteTiles(cfg.outputDir, baseName, img.raster, img.bounds)
		if err != nil {
			return err
		}
		cm := buildCoverageMeta(tiles, rangeKm, cfg, note)
		if m.Coverage == nil {
			m.Coverage = &coverageOutputs{}
		}
		assign(&cm)
		return writeMeta()
	}

	// recordTier appends one tier's timing/backend/outcome to the analytics
	// run record — called for every tier actually attempted (not one
	// skipped by GPU gating, which has no meaningful backend/duration of
	// its own to report), whether it succeeded (terr == nil) or its
	// writeTier call failed (terr != nil, right before run() itself
	// returns that same error and aborts remaining tiers) — each tier is
	// its own job dispatched to whichever backend serves it, so it can
	// fail independently of the others and the analytics run history
	// should show exactly which one did.
	recordTier := func(name string, start time.Time, terr error) {
		tr := analytics.TierRecord{
			Name:      name,
			Backend:   prog.LastBackend(),
			DurationS: time.Since(start).Seconds(),
			Success:   terr == nil,
		}
		if terr != nil {
			tr.Error = terr.Error()
		}
		tierRecords = append(tierRecords, tr)
	}

	// shouldComputeTier reports whether a tier needs recomputing: either
	// forceAllTiers is set (the blunt "ignore freshness entirely"
	// override — see its own doc comment on appConfig), or the tier's
	// previous output (nil on a genuine first run) didn't already finish
	// today. This is what lets -force mean "make sure a run happens now"
	// without also meaning "redo every expensive Precision pass that
	// already ran a few hours ago" — the exact scenario a deploy-time
	// restart or an /admin/recompute call hits.
	// Scheduled mode instead reuses only tiers completed since its cron slot.
	shouldComputeTier := func(name string, existing *coverageMeta) bool {
		if visibilityGeneration > 0 && cfg.coverageProgressive && (name == "standard" || name == "precision") {
			if existing == nil || len(existing.Tiles) == 0 {
				return true
			}
			for _, tile := range existing.Tiles {
				image := filepath.ToSlash(tile.Image)
				if !strings.HasPrefix(image, "tiles/"+name+"/") || strings.Contains(image, "..") ||
					!tile.PublicRFProof.Matches(filepath.Join(cfg.outputDir, filepath.FromSlash(image)), visibilityGeneration) {
					return true
				}
			}
		}
		return incompleteTier(previous, name) || tierNeedsCompute(cfg, existing, time.Now())
	}
	allowTier := func(requiresGPU bool) bool {
		// Remote mode has one preflight and every dispatch must succeed remotely.
		// A disconnect mid-run is a parked job, not a silently skipped tier.
		return engine.RemoteOnly() || !requiresGPU || engine.Available()
	}
	rasterStandard := func(sites []propagation.Site, bounds propagation.Bounds, update func(int, int)) (*image.NRGBA, error) {
		if engine.RemoteOnly() {
			return coverage.RasterSupersampledChunked(engine, bounds, cfg.demZoom, cfg.demCacheDir, cfg.demTileURLBase,
				httpClient, sites, cfg.coverageImageWidth, 1, cfg.propagation, cfg.coverageMaxAlpha, update)
		}
		return coverage.Raster(engine, grid, sites, bounds, cfg.coverageImageWidth, cfg.propagation, cfg.coverageMaxAlpha, update)
	}

	if haveBounds {
		gpuOK := allowTier(cfg.standardRequiresGPU)
		if gpuOK && shouldComputeTier("standard", m.Coverage.Standard) {
			tierStart := time.Now()
			prog.Update("computing_coverage", 0, 1, "Computing terrain-aware coverage")
			const standardNote = "Terrain-aware estimate: free-space path loss + single-knife-edge diffraction over real elevation data (earth curvature included). Does not model foliage or buildings, and assumes one dominant obstruction per path."
			if cfg.coverageProgressive {
				previous := m.Coverage.Standard
				previousTiles := []coverage.Tile(nil)
				if previous != nil {
					previousTiles = previous.Tiles
				}
				m.Run.Tiers["standard"] = tierRunState{State: "computing"}
				tiles, tierErr := coverage.RasterProgressiveChunked(
					engine, bounds, cfg.demZoom, cfg.demCacheDir, cfg.demTileURLBase,
					httpClient, sites, cfg.coverageImageWidth, 1, cfg.propagation,
					cfg.coverageMaxAlpha,
					coverage.ProgressiveOptions{
						OutputDir: cfg.outputDir, Tier: "standard", RunID: activeRunID, VisibilityGeneration: visibilityGeneration,
						TileSize: cfg.coveragePublicationTileSize,
						OnTile: func(completed, total int, current []coverage.Tile) error {
							cm := buildCoverageMeta(mergeCoverageTiles(previousTiles, current), rangeKm, cfg, standardNote)
							m.Coverage.Standard = &cm
							m.Run.Tiers["standard"] = tierRunState{State: "computing", CompletedTiles: completed, TotalTiles: total}
							return writeMeta()
						},
					},
					func(done, total int) {
						prog.Update("computing_coverage", done, total, fmt.Sprintf("Computing Standard coverage: %d%%", done*100/total))
					},
				)
				if tierErr != nil {
					state := m.Run.Tiers["standard"]
					state.State, state.Failure = "failed", coverageFailure(tierErr)
					m.Run.Tiers["standard"] = state
					m.Run.Failure = coverageFailure(tierErr)
					_ = writeMeta()
					prog.Update("error", state.CompletedTiles, state.TotalTiles, coverageFailure(tierErr))
					recordTier("standard", tierStart, tierErr)
					return tierErr
				}
				cm := buildCoverageMeta(tiles, rangeKm, cfg, standardNote)
				m.Coverage.Standard = &cm
				m.Run.Tiers["standard"] = tierRunState{State: "available", CompletedTiles: len(tiles), TotalTiles: len(tiles)}
				if err := writeMeta(); err != nil {
					return err
				}
			} else {
				raster, err := rasterStandard(sites, bounds,
					func(done, total int) {
						prog.Update("computing_coverage", done, total, fmt.Sprintf("Computing coverage: row %d/%d", done, total))
					})
				if err != nil {
					prog.Update("error", 0, 0, coverageFailure(err))
					recordTier("standard", tierStart, err)
					return err
				}
				img := &imageResult{raster: raster, bounds: bounds}
				if err := writeTier("coverage", img, standardNote,
					func(cm *coverageMeta) { m.Coverage.Standard = cm }); err != nil {
					prog.Update("error", 0, 0, coverageFailure(err))
					recordTier("standard", tierStart, err)
					return err
				}
			}
			recordTier("standard", tierStart, nil)
		} else if !gpuOK {
			log.Printf("coverage: coverage.standard_requires_gpu=true but no GPU (local or remote) is available — skipping standard coverage raster")
		} else {
			log.Printf("coverage: standard coverage raster already computed today (%s) — skipping recompute (pass -force-all-tiers to override)", m.Coverage.Standard.GeneratedAt)
			m.Run.Tiers["standard"] = tierRunState{State: "available", CompletedTiles: len(m.Coverage.Standard.Tiles), TotalTiles: len(m.Coverage.Standard.Tiles)}
		}

		// Per-scope standard-tier coverage: the same model as the "standard"
		// tier above, but each region gets its own raster computed from only
		// the repeaters actually in that region (observed_scopes, falling
		// back to default_scope — see repeaterInScope), so e.g. "#fif"'s
		// raster shows where Fife's own repeaters actually reach, not
		// diluted by every other region's. Reuses the whole-region grid
		// already loaded above rather than refetching terrain per scope —
		// each scope's own bounds (padded rangeKm around just its own
		// repeaters, not the whole region) is a subset of what's already
		// resident. Gated on scope observation being enabled: without it,
		// there's no reliable per-repeater region membership at scale (see
		// observeRepeaterScopes — default_scope alone is sparse in practice),
		// so there'd be nothing meaningful to split by.
		if cfg.scopeObservationEnabled && len(knownRegionNames) > 0 {
			if allowTier(cfg.standardRequiresGPU) {
				tierStart := time.Now()
				for i, scopeName := range knownRegionNames {
					prog.Update("computing_scope_coverage", i, len(knownRegionNames), fmt.Sprintf("Computing per-scope coverage (%d/%d): %s", i+1, len(knownRegionNames), scopeName))

					var scopeSites []propagation.Site
					var scopePoints []coverage.Point
					for j, n := range selected {
						if repeaterInScope(n, scopeName, observedScopes) {
							scopeSites = append(scopeSites, sites[j])
							scopePoints = append(scopePoints, coverage.Point{Lat: *n.Lat, Lon: *n.Lon})
						}
					}
					if len(scopeSites) == 0 {
						continue
					}
					if !tierNeedsCompute(cfg, m.ScopeCoverage[scopeName], time.Now()) {
						log.Printf("coverage: per-scope coverage for %s already computed today — skipping recompute (pass -force-all-tiers to override)", scopeName)
						continue // seeded m.ScopeCoverage[scopeName] (from previousScopeCoverage) is left as-is
					}
					scopeBounds, ok := coverage.RasterBounds(scopePoints, rangeKm)
					if !ok {
						continue
					}
					scopeRaster, err := rasterStandard(scopeSites, scopeBounds, nil)
					if err != nil {
						prog.Update("error", 0, 0, coverageFailure(err))
						recordTier("scope_coverage", tierStart, err)
						return err
					}
					tiles, err := coverage.WriteTiles(cfg.outputDir, "coverage-scope-"+scopeSlug(scopeName), scopeRaster, scopeBounds)
					if err != nil {
						prog.Update("error", 0, 0, coverageFailure(err))
						recordTier("scope_coverage", tierStart, err)
						return fmt.Errorf("writing per-scope coverage tiles for %s: %w", scopeName, err)
					}
					cm := buildCoverageMeta(tiles, rangeKm, cfg, fmt.Sprintf("Standard-tier coverage computed using only repeaters observed in region %s (%d repeater(s)).", scopeName, len(scopeSites)))
					if m.ScopeCoverage == nil {
						m.ScopeCoverage = map[string]*coverageMeta{}
					}
					m.ScopeCoverage[scopeName] = &cm
					if err := writeMeta(); err != nil {
						prog.Update("error", 0, 0, coverageFailure(err))
						recordTier("scope_coverage", tierStart, err)
						return fmt.Errorf("writing %s: %w", metaPath, err)
					}
				}
				prog.Update("computing_scope_coverage", len(knownRegionNames), len(knownRegionNames), fmt.Sprintf("Computed coverage for %d region(s)", len(knownRegionNames)))
				recordTier("scope_coverage", tierStart, nil)
			} else {
				log.Printf("coverage: coverage.standard_requires_gpu=true but no GPU (local or remote) is available — skipping per-scope coverage rasters")
			}
		}

		// The calibration search itself already ran above regardless of GPU
		// gating — it's a cheap CPU-only ring search, and its per-repeater
		// results (calibration_offset_m etc.) are valuable on their own
		// even without rendering a full calibrated coverage raster. Only
		// the raster itself (which goes through engine.Margins/GPU) is
		// gated.
		calibratedGpuOK := cfg.calibrationEnabled && (allowTier(cfg.calibratedRequiresGPU))
		if cfg.calibrationEnabled && calibratedGpuOK && shouldComputeTier("calibrated", m.Coverage.Calibrated) {
			tierStart := time.Now()
			prog.Update("computing_coverage_calibrated", 0, 1, "Computing coverage from calibrated positions")
			calibratedRaster, err := rasterStandard(calibratedSites, bounds,
				func(done, total int) {
					prog.Update("computing_coverage_calibrated", done, total, fmt.Sprintf("Computing calibrated coverage: row %d/%d", done, total))
				})
			if err != nil {
				prog.Update("error", 0, 0, coverageFailure(err))
				recordTier("calibrated", tierStart, err)
				return err
			}
			calibratedImg := &imageResult{raster: calibratedRaster, bounds: bounds}
			if err := writeTier("coverage-calibrated", calibratedImg,
				"As above, but positions are nudged (within a bounded radius) toward wherever the terrain model best explains each repeater's actually-observed reach data. See each repeater's calibration_offset_m/calibration_score_before/calibration_score_after properties.",
				func(cm *coverageMeta) { m.Coverage.Calibrated = cm }); err != nil {
				prog.Update("error", 0, 0, coverageFailure(err))
				recordTier("calibrated", tierStart, err)
				return err
			}
			recordTier("calibrated", tierStart, nil)
		} else if cfg.calibrationEnabled && !calibratedGpuOK {
			log.Printf("coverage: coverage.calibrated_requires_gpu=true but no GPU (local or remote) is available — skipping calibrated coverage raster")
		} else if cfg.calibrationEnabled {
			log.Printf("coverage: calibrated coverage raster already computed today (%s) — skipping recompute (pass -force-all-tiers to override)", m.Coverage.Calibrated.GeneratedAt)
		}

		// grid's last use was the calibrated raster just above — release its
		// (mmap-backed, but still actively touched while in use) memory
		// before loading the much bigger precision grid below, rather than
		// letting both be resident at once for the rest of the run.
		if grid != nil {
			grid.Close()
		}

		precisionGpuOK := allowTier(cfg.precisionRequiresGPU)
		calibratedPrecisionGpuOK := cfg.calibrationEnabled && (allowTier(cfg.calibratedPrecisionRequiresGPU))
		// Folds the same-day freshness check in here too (not just the GPU
		// gate) — so when both precision tiers already ran today, the
		// entire high-resolution terrain fetch below is skipped as well,
		// not just the raster compute itself. This is the expensive case
		// the whole shouldComputeTier mechanism exists for.
		precisionNeedsCompute := shouldComputeTier("precision", m.Coverage.Precision)
		standardLive := m.Coverage.Standard != nil && len(m.Coverage.Standard.Tiles) > 0
		precisionAllowed := precisionGpuOK && precisionNeedsCompute && standardLive
		calibratedPrecisionAllowed := cfg.calibrationEnabled && calibratedPrecisionGpuOK && shouldComputeTier("calibrated_precision", m.Coverage.CalibratedPrecision)
		if precisionAllowed && cfg.coveragePrecisionMinFreeDiskGB > 0 {
			minimumBytes := uint64(cfg.coveragePrecisionMinFreeDiskGB * 1024 * 1024 * 1024)
			outputFree, outputErr := sysinfo.FreeDiskBytes(cfg.outputDir)
			demFree, demErr := sysinfo.FreeDiskBytes(cfg.demCacheDir)
			if outputErr != nil || demErr != nil || outputFree < minimumBytes || demFree < minimumBytes {
				reason := fmt.Sprintf("Precision resource gate failed: require %.1f GiB free (output=%0.1f GiB, DEM=%0.1f GiB)", cfg.coveragePrecisionMinFreeDiskGB, float64(outputFree)/float64(1<<30), float64(demFree)/float64(1<<30))
				if outputErr != nil || demErr != nil {
					reason = fmt.Sprintf("Precision resource gate failed: output check=%v, DEM check=%v", outputErr, demErr)
				}
				precisionAllowed = false
				m.Run.Tiers["precision"] = tierRunState{State: "failed", Failure: reason}
				m.Run.Failure = reason
				_ = writeMeta()
				log.Printf("coverage: %s", reason)
			}
		}

		if !precisionGpuOK {
			log.Printf("coverage: coverage.precision_requires_gpu=true but no GPU (local or remote) is available — skipping precision coverage raster")
		} else if !standardLive {
			log.Printf("coverage: Standard is not live yet — deferring Precision")
		} else if !precisionNeedsCompute {
			log.Printf("coverage: precision coverage raster already computed today (%s) — skipping recompute (pass -force-all-tiers to override)", m.Coverage.Precision.GeneratedAt)
			m.Run.Tiers["precision"] = tierRunState{State: "available", CompletedTiles: len(m.Coverage.Precision.Tiles), TotalTiles: len(m.Coverage.Precision.Tiles)}
		}
		if cfg.calibrationEnabled && !calibratedPrecisionGpuOK {
			log.Printf("coverage: coverage.calibrated_precision_requires_gpu=true but no GPU (local or remote) is available — skipping calibrated precision coverage raster")
		} else if cfg.calibrationEnabled && !calibratedPrecisionAllowed {
			log.Printf("coverage: calibrated precision coverage raster already computed today (%s) — skipping recompute (pass -force-all-tiers to override)", m.Coverage.CalibratedPrecision.GeneratedAt)
		}

		// The Precision raster's own terrain is no longer loaded as one
		// whole-region grid here — a grid spanning all of Scotland at this
		// DEM zoom can run into several GB, which is what OOM-killed the
		// remote GPU worker in production. coverage.RasterSupersampledChunked
		// loads it in geographic tiles instead (see
		// compute.Engine.MarginsChunked), each released before the next
		// starts. Site ground heights still need one point lookup each —
		// loadLocalGrid below covers just the repeaters themselves, not the
		// whole region, since that's a tiny fraction of the area.
		if precisionAllowed || calibratedPrecisionAllowed {
			sitePoints := make([]coverage.Point, 0, len(selected)+len(calibratedSites))
			for _, n := range selected {
				sitePoints = append(sitePoints, coverage.Point{Lat: *n.Lat, Lon: *n.Lon})
			}
			for _, s := range calibratedSites {
				sitePoints = append(sitePoints, coverage.Point{Lat: s.Lat, Lon: s.Lon})
			}
			prog.Update("loading_precision_terrain", 0, 1, "Fetching high-resolution elevation tiles for repeater sites")
			siteGrounds, err := loadSiteGrounds(sitePoints, cfg.coveragePrecisionDemZoom, cfg.demCacheDir, cfg.demTileURLBase, httpClient, func(done, total int) {
				prog.Update("loading_precision_terrain", done, total, fmt.Sprintf("Fetching Precision transmitter terrain (%d/%d)", done, total))
			})
			if err != nil {
				prog.Update("error", 0, 0, coverageFailure(err))
				return err
			}

			if precisionAllowed {
				tierStart := time.Now()
				precisionSites := make([]propagation.Site, len(selected))
				for i, n := range selected {
					groundM := siteGrounds[i]
					precisionSites[i] = propagation.Site{
						Lat:       *n.Lat,
						Lon:       *n.Lon,
						GroundM:   groundM,
						TxHeightM: groundM + cfg.propagation.AntennaHeightM,
					}
				}
				prog.Update("computing_coverage_precision", 0, 1, "Computing high-resolution coverage")
				const precisionNote = "Same HopReach model and reported positions as Standard, rendered at 6,000 served pixels with DEM zoom 13 and 2x supersampling."
				if cfg.coverageProgressive {
					previous := m.Coverage.Precision
					previousTiles := []coverage.Tile(nil)
					if previous != nil {
						previousTiles = previous.Tiles
					}
					m.Run.Tiers["precision"] = tierRunState{State: "computing"}
					tiles, tierErr := coverage.RasterProgressiveChunked(
						engine, bounds, cfg.coveragePrecisionDemZoom, cfg.demCacheDir,
						cfg.demTileURLBase, httpClient, precisionSites,
						cfg.coveragePrecisionWidth, cfg.coveragePrecisionSupersample,
						cfg.propagation, cfg.coverageMaxAlpha,
						coverage.ProgressiveOptions{
							OutputDir: cfg.outputDir, Tier: "precision", RunID: activeRunID, VisibilityGeneration: visibilityGeneration,
							TileSize: cfg.coveragePublicationTileSize,
							OnTile: func(completed, total int, current []coverage.Tile) error {
								cm := buildCoverageMetaAtZoom(mergeCoverageTiles(previousTiles, current), rangeKm, cfg, cfg.coveragePrecisionDemZoom, precisionNote)
								m.Coverage.Precision = &cm
								m.Run.Tiers["precision"] = tierRunState{State: "computing", CompletedTiles: completed, TotalTiles: total}
								return writeMeta()
							},
						},
						func(done, total int) {
							prog.Update("computing_coverage_precision", done, total, fmt.Sprintf("Computing Precision coverage: %d%%", done*100/total))
						},
					)
					if tierErr != nil {
						state := m.Run.Tiers["precision"]
						state.State, state.Failure = "failed", coverageFailure(tierErr)
						m.Run.Tiers["precision"] = state
						m.Run.Failure = coverageFailure(tierErr)
						_ = writeMeta()
						prog.Update("error", state.CompletedTiles, state.TotalTiles, coverageFailure(tierErr))
						recordTier("precision", tierStart, tierErr)
						return tierErr
					}
					cm := buildCoverageMetaAtZoom(tiles, rangeKm, cfg, cfg.coveragePrecisionDemZoom, precisionNote)
					m.Coverage.Precision = &cm
					m.Run.Tiers["precision"] = tierRunState{State: "available", CompletedTiles: len(tiles), TotalTiles: len(tiles)}
					if err := writeMeta(); err != nil {
						return err
					}
				} else {
					precisionRaster, err := coverage.RasterSupersampledChunked(engine, bounds, cfg.coveragePrecisionDemZoom, cfg.demCacheDir, cfg.demTileURLBase, httpClient, precisionSites, cfg.coveragePrecisionWidth, cfg.coveragePrecisionSupersample, cfg.propagation, cfg.coverageMaxAlpha,
						func(done, total int) {
							prog.Update("computing_coverage_precision", done, total, fmt.Sprintf("Computing precision coverage: %d%%", done*100/total))
						})
					if err != nil {
						prog.Update("error", 0, 0, coverageFailure(err))
						recordTier("precision", tierStart, err)
						return err
					}
					precisionImg := &imageResult{raster: precisionRaster, bounds: bounds}
					if err := writeTier("coverage-precision", precisionImg, precisionNote,
						func(cm *coverageMeta) { cm.DEMZoom = cfg.coveragePrecisionDemZoom; m.Coverage.Precision = cm }); err != nil {
						prog.Update("error", 0, 0, coverageFailure(err))
						recordTier("precision", tierStart, err)
						return err
					}
				}
				recordTier("precision", tierStart, nil)
			}

			if calibratedPrecisionAllowed {
				tierStart := time.Now()
				precisionCalibratedSites := make([]propagation.Site, len(selected))
				for i := range selected {
					groundM := siteGrounds[len(selected)+i]
					precisionCalibratedSites[i] = propagation.Site{
						Lat:       calibratedSites[i].Lat,
						Lon:       calibratedSites[i].Lon,
						GroundM:   groundM,
						TxHeightM: groundM + cfg.propagation.AntennaHeightM,
					}
				}
				prog.Update("computing_coverage_calibrated_precision", 0, 1, "Computing high-resolution coverage from calibrated positions")
				calibratedPrecisionRaster, err := coverage.RasterSupersampledChunked(engine, bounds, cfg.coveragePrecisionDemZoom, cfg.demCacheDir, cfg.demTileURLBase, httpClient, precisionCalibratedSites, cfg.coveragePrecisionWidth, cfg.coveragePrecisionSupersample, cfg.propagation, cfg.coverageMaxAlpha,
					func(done, total int) {
						prog.Update("computing_coverage_calibrated_precision", done, total, fmt.Sprintf("Computing calibrated precision coverage: %d%%", done*100/total))
					})
				if err != nil {
					prog.Update("error", 0, 0, coverageFailure(err))
					recordTier("calibrated_precision", tierStart, err)
					return err
				}
				calibratedPrecisionImg := &imageResult{raster: calibratedPrecisionRaster, bounds: bounds}
				if err := writeTier("coverage-calibrated-precision", calibratedPrecisionImg,
					"Same model and calibrated positions as Calibrated, rendered at a much higher pixel resolution for a sharper result.",
					func(cm *coverageMeta) { m.Coverage.CalibratedPrecision = cm }); err != nil {
					prog.Update("error", 0, 0, coverageFailure(err))
					recordTier("calibrated_precision", tierStart, err)
					return err
				}
				recordTier("calibrated_precision", tierStart, nil)
			}
		}
	}

	m.Complete = true
	m.CompletedAt = time.Now().UTC().Format(time.RFC3339)
	if err := writeMeta(); err != nil {
		prog.Update("error", 0, 0, coverageFailure(err))
		return fmt.Errorf("writing %s: %w", metaPath, err)
	}

	prog.Update("done", 1, 1, fmt.Sprintf("%d repeaters, coverage up to date", len(features)))

	log.Printf("wrote %d/%d repeaters within region (scope=%q) -> %s (active=%d degraded=%d silent=%d)",
		len(features), len(nodes), cfg.requiredScope, geoPath, counts["active"], counts["degraded"], counts["silent"])
	return nil
}
