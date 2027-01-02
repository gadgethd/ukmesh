import { randomUUID } from 'node:crypto';
import type { PoolClient } from 'pg';
import { outcomes } from './metrics.js';
import type { Accepted } from './wire.js';

export async function incident(client: PoolClient, key: string, category: string, serious: boolean, at: Date) {
  const inserted = await client.query(`INSERT INTO core.device_incidents(id,node_id,category,serious,detected_at)
    VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, [randomUUID(),key,category,serious,at]);
  if (inserted.rowCount) {
    await client.query('UPDATE core.device_observers SET revision=revision+1 WHERE node_id=$1', [key]);
    outcomes.inc({ operation: 'incident', outcome: category });
  }
}

type Activity = {
  first: number; count: number; ids: Set<string>; longPaths: number; historical: number;
  position?: { cell: [number,number]; at: number };
};

// Statistical review only, including after approval. This cache keeps up to a
// minute of counts per active radio and one coarse cell from its own advert.
// No IP, RF contents, exact position, paths or names are persisted.
export class ActivityMonitor {
  private radios = new Map<string,Activity>();
  forget(key: string) { this.radios.delete(key); }
  observe(key: string, event: Accepted, time: number) {
    const flags: [string,boolean][] = [];
    let state=this.radios.get(key);
    if (!state || time-state.first>=60_000) {
      state={first:time,count:0,ids:new Set(),longPaths:0,historical:0,
        position: state?.position && time-state.position.at<3_600_000 ? state.position : undefined};
      this.radios.delete(key);
      if (this.radios.size>=4096) this.radios.delete(this.radios.keys().next().value!);
      this.radios.set(key,state);
    }
    if (event.cell) {
      if (state.position && time-state.position.at<3600000 &&
        event.cell.some((deg,i)=>Math.abs(deg-state!.position!.cell[i]!)>=3)) flags.push(['location_change',false]);
      state.position={cell:event.cell,at:time};
    }
    if (event.rx && event.packetId) {
      if (state.ids.size<3) state.ids.add(event.packetId);
      state.count++;
      if (state.count===50 && state.ids.size<=2) flags.push(['repeated_stream',true]);
      if (state.count===120) flags.push(['rate_change',false]);
      if ((event.hops ?? 0)>=32 && ++state.longPaths===8) flags.push(['route_anomaly',false]);
      if (event.historical && ++state.historical===8) flags.push(['old_adverts',false]);
    }
    return flags;
  }
}

// Bound work at each scheduled boundary. A batch matching almost exactly in
// time with another stream is worth investigating. Correlation is never a
// witness by itself, and neither heuristic can automatically quarantine a key.
export async function checkStreams(client: PoolClient,key: string,start: Date,end: Date,now: Date) {
  const row=(await client.query(`WITH sample AS MATERIALIZED (
      SELECT packet_id,network,received_at FROM core.device_receipts WHERE node_id=$1
        AND received_at>=$2 AND received_at<$3 ORDER BY received_at DESC LIMIT 512
    ), paired AS (
      SELECT s.packet_id,p.node_id FROM sample s JOIN core.device_receipts p
        ON p.network=s.network AND p.packet_id=s.packet_id AND p.node_id<>$1
        AND p.received_at BETWEEN s.received_at-interval '5 ms' AND s.received_at+interval '5 ms'
      UNION ALL
      SELECT s.packet_id,w.node_id FROM sample s JOIN core.device_witnesses w
        ON w.network=s.network AND w.packet_id=s.packet_id AND w.node_id<>$1
        AND w.received_at BETWEEN s.received_at-interval '5 ms' AND s.received_at+interval '5 ms'
    )
    SELECT (SELECT count(DISTINCT packet_id) FROM sample)::int AS total,
      (SELECT count(DISTINCT packet_id) FROM paired GROUP BY node_id ORDER BY 1 DESC LIMIT 1)::int AS simultaneous,
      (SELECT count(DISTINCT s.packet_id) FROM sample s WHERE EXISTS (
        SELECT 1 FROM core.device_witnesses w WHERE w.packet_id=s.packet_id AND w.network=s.network
          AND w.received_at<s.received_at-interval '1 day' AND w.node_id<>$1))::int AS historical`,[key,start,end])).rows[0];
  if (row.total<30) return;
  if (row.simultaneous>=row.total*.9) await incident(client,key,'correlated_stream',true,now);
  if (row.historical>=row.total*.9) await incident(client,key,'historical_stream',true,now);
}
