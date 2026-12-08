import assert from 'node:assert/strict';
import test from 'node:test';
import type { Map, StyleSpecification } from './maplibre.js';
import { installUkPlaceLabels } from './basemapLabels.js';
import { bindBasemapRecovery, reattachMapStyle, setBasemapStyle } from './mapStyleLifecycle.js';

test('disposing basemap recovery removes all subscriptions and its watchdog', () => {
  const listeners = new globalThis.Map<string, unknown>();
  const activeTimers = new Set<number>();
  let nextTimer = 1;
  const map = {
    on(event: string, listener: unknown) { listeners.set(event, listener); },
    off(event: string, listener: unknown) {
      assert.equal(listeners.get(event), listener);
      listeners.delete(event);
    },
    setStyle() { assert.fail('disposed callbacks cannot replace map styles'); },
  } as unknown as Map;
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, 'window');
  Object.defineProperty(globalThis, 'window', { configurable: true, value: {
    setTimeout() {
      const id = nextTimer++;
      activeTimers.add(id);
      return id;
    },
    clearTimeout(id: number) { activeTimers.delete(id); },
  } });
  try {
    const basemapNonceRef = { current: 0 };
    const lifecycle = bindBasemapRecovery(map, {
      isCurrent: () => true, mapLightRef: { current: false }, styleUrlRef: { current: '' },
      mapLoadedRef: { current: false }, hasLoadedStyleRef: { current: false }, basemapModeRef: { current: 'remote' },
      basemapNonceRef, basemapPhaseRef: { current: 'loading' }, setBasemapPhase() {}, watchLoading() {},
      rehydrateMapStyle() {}, installInteractionHandlers() {}, notifyMapReady() {},
    });
    assert.deepEqual([...listeners.keys()], ['sourcedata', 'sourcedataloading', 'style.load']);
    assert.equal(activeTimers.size, 1);
    lifecycle.dispose();
    lifecycle.dispose();
    lifecycle.retry();
    lifecycle.restartHealth();
    assert.equal(listeners.size, 0);
    assert.equal(activeTimers.size, 0);
    assert.equal(basemapNonceRef.current, 0);
  } finally {
    if (descriptor) Object.defineProperty(globalThis, 'window', descriptor);
    else Reflect.deleteProperty(globalThis, 'window');
  }
});

test('the first fallback replaces a style that never loaded', () => {
  const received: unknown[][] = [];
  const map = {
    getStyle: () => undefined,
    setStyle: (...args: unknown[]) => { received.push(args); },
  } as unknown as Map;
  const fallback: StyleSpecification = { version: 8, sources: {}, layers: [] };
  setBasemapStyle(map, fallback, 1);
  assert.deepEqual(received, [[fallback, { diff: false }]]);
});

test('style replacement restores live and planning layers and preserves the selected node', () => {
  const sources = new Set<string>();
  const layers = new Set<string>();
  const calls: unknown[][] = [];
  const map = {
    getSource: (id: string) => sources.has(id) ? { setData() {} } : undefined,
    addSource: (id: string) => sources.add(id),
    getLayer: (id: string) => layers.has(id),
    addLayer: (layer: { id: string }) => layers.add(layer.id),
    setPaintProperty() {},
    setFilter: (id: string, filter: unknown) => calls.push([id, filter]),
  } as unknown as Map;
  reattachMapStyle(map, {
    showLinks: true, light: false, fallback: true, showTerrain: false, animateTerrain: false,
    selectedNodeId: 'synthetic-selection', allowsRemoteLabels: () => false,
    resetLiveSources: () => {
      assert.ok(sources.has('nodes'));
      calls.push(['live']);
    },
    restorePlanningLayers: () => {
      assert.ok(sources.has('planned-pins'));
      calls.push(['planning']);
    },
  });
  const filter = ['==', ['get', 'node_id'], 'synthetic-selection'];
  assert.deepEqual(calls, [['live'], ['planning'], ['node-dots-selected-halo', filter], ['node-dots-selected', filter]]);
});

test('pending label data cannot write into an obsolete map style', async t => {
  let finishFetch!: (response: Response) => void;
  t.mock.method(globalThis, 'fetch', () => new Promise<Response>(resolve => { finishFetch = resolve; }));
  let current = true;
  const map = {
    getSource: () => undefined,
    addSource: () => assert.fail('obsolete style received new labels'),
    addLayer: () => assert.fail('obsolete style received a new layer'),
  } as unknown as Map;
  const pending = installUkPlaceLabels(map, 'dark', () => current);
  current = false;
  finishFetch(Response.json({ type: 'FeatureCollection', features: [] }));
  await pending;
});
