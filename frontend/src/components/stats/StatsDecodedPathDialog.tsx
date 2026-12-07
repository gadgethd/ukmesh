import React, { useMemo, useEffect } from 'react';
import type * as maplibregl from 'maplibre-gl';
import { AnimatedPathOverlay, type AerialPath } from '../Map/AnimatedPathOverlay.js';
import { OPENFREEMAP_STYLE_DARK } from '../Map/mapConfig.js';

import { Dialog, DialogTitle } from '../ui/Dialog.js';
import type { DecodedPathNode } from './StatsPrimitives.js';

export interface DecodedPathSelection {
  title: string;
  hash: string | null;
  hops: number | null;
  nodes: DecodedPathNode[];
}

export const StatsDecodedPathDialog: React.FC<{
  selection: DecodedPathSelection | null;
  onClose: () => void;
}> = ({ selection, onClose }) => {
  const nodes = useMemo(
    () => (selection?.nodes ?? []).filter(
      (node) => Number.isFinite(node.lat) && Number.isFinite(node.lon),
    ),
    [selection],
  );
  if (!selection || nodes.length < 2) return null;

  return (
    <Dialog
      isOpen
      onOpenChange={(open) => { if (!open) onClose(); }}
      ariaLabel="Decoded path map"
      overlayClassName="disclaimer-overlay"
      className="stats-page__path-modal"
    >
      {(close) => (
        <>
          <div className="stats-page__path-modal-header">
            <div>
              <DialogTitle className="stats-page__path-modal-title">{selection.title}</DialogTitle>
              <p className="stats-page__path-modal-sub">
                {selection.hash} · {selection.hops ?? 0} hops
              </p>
            </div>
            <button
              type="button"
              className="disclaimer-modal__close stats-page__path-modal-close"
              onClick={close}
            >
              Close
            </button>
          </div>
          <div className="stats-page__path-modal-map">
            <DecodedPathMapView nodes={nodes} />
          </div>
          <div className="stats-page__path-modal-list">
            {nodes.map((node) => (
              <div key={`${node.node_id}-label-${node.ord}`} className="stats-page__path-modal-node">
                <span>{node.ord}</span>
                <strong>
                  {node.name ?? node.node_id}
                  {node.name === 'Redacted repeater' ? ' · approximate within 1 mile' : ''}
                </strong>
              </div>
            ))}
          </div>
        </>
      )}
    </Dialog>
  );
};

const DecodedPathMapView: React.FC<{ nodes: DecodedPathNode[] }> = ({ nodes }) => {
  const containerRef = React.useRef<HTMLDivElement>(null);
  const [mapInstance, setMapInstance] = React.useState<maplibregl.Map | null>(null);
  const paths = React.useMemo<AerialPath[]>(() => [{
    id: 'decoded-path',
    confidence: 1,
    nodes: nodes.map((node) => ({
      position: [Number(node.lon), Number(node.lat)],
      nodeId: node.node_id,
      name: node.name ?? undefined,
    })),
  }], [nodes]);
  useEffect(() => {
    if (!containerRef.current || nodes.length < 2) return undefined;
    let cancelled = false;
    let map: maplibregl.Map | null = null;
    void Promise.all([
      import('../Map/maplibre.js'),
      import('maplibre-gl/dist/maplibre-gl.css'),
    ]).then(([maplibreModule]) => {
      if (cancelled || !containerRef.current) return;
      const maplibre = maplibreModule;
      map = new maplibre.Map({
        container: containerRef.current,
        style: OPENFREEMAP_STYLE_DARK,
        center: [Number(nodes[0]!.lon), Number(nodes[0]!.lat)],
        zoom: 8,
      });
      map.on('load', () => {
        if (cancelled || !map) return;
        const bounds = new maplibre.LngLatBounds();
        for (const node of nodes) bounds.extend([Number(node.lon), Number(node.lat)]);
        map.fitBounds(bounds, { padding: 24, animate: false });
        map.setPitch(50);
        map.setBearing(-8);
        setMapInstance(map);
      });
    });
    return () => {
      cancelled = true;
      setMapInstance(null);
      map?.remove();
    };
  }, [nodes]);
  return (
    <div style={{ position: 'relative', height: '100%', width: '100%' }}>
      <div ref={containerRef} style={{ height: '100%', width: '100%' }} />
      <AnimatedPathOverlay map={mapInstance} paths={paths} active />
    </div>
  );
};
