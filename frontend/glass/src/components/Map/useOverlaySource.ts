import { useEffect } from 'react';
import type { GeoJSONSource, Map } from './maplibre.js';
import { useCommittedRef } from '../../hooks/useCommittedRef.js';

/** Install populated local data before the layers that consume it. A replacement
 * style discards all sources, so restore the latest selection on style.load.
 * Never hold local features behind a remote tile, sprite or font request. */
export function useOverlaySource(map: Map | null, id: string, data: GeoJSON.FeatureCollection) {
  const latest = useCommittedRef(data);
  useEffect(() => {
    map?.getSource<GeoJSONSource>(id)?.setData(data);
  }, [map, id, data]);
  useEffect(() => {
    if (!map) return;
    const install = () => {
      if (map.getStyle() && !map.getSource(id)) map.addSource(id, { type: 'geojson', data: latest.current });
    };
    install();
    map.on('style.load', install);
    return () => { map.off('style.load', install); };
  }, [map, id, latest]);
}
