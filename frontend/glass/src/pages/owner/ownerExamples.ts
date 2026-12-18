import type { LastHopStrengthPoint, LastHopWindow, OwnerStatus } from '../../features/owner/model.js';
import archive from '../ukmesh/records.json';

// The archive contains public receptions, not private status or packet data.
// All examples below are deterministic, generated locally, and never submitted.
export const hourTotal = (counts: number[]) => counts.reduce((a,b) => a+b, 0);
export const sites = [...archive].sort((a,b) => hourTotal(b.counts)-hourTotal(a.counts)).slice(0,3);
const end = Date.UTC(2026,11,13,16,30);
const stamp = (minutes: number) => new Date(end - minutes*60000).toISOString();
export const peers = ['Hilltop', 'West Ridge', 'Valley', 'North Field'].map((name,i) => ({
  name, id: 'EX-0'+(i+1), rssi: -98-i*6, snr: 6-i*3,
  last_seen_at: stamp(i*4+1), sampled_at: stamp(0),
  received: 153-24*i, sent: 64-i*11, loss: 104+i*9,
}));

export function exampleSignal(index: number, range: LastHopWindow): LastHopStrengthPoint[] {
  const hourly = range === '7d';
  return Array.from({length: hourly?168:60}, (_,i) =>
    peers.slice(0,3).map((peer,j): LastHopStrengthPoint => ({
      bucket: stamp(i*(hourly?60:720)), lastHopNodeId:peer.id, lastHopName:peer.name,
      resolution:'direct', avgRssi:peer.rssi-index*4, sampleCount:5+i%7,
      avgSnr: Math.round((peer.snr-index*3+Math.sin(i*.24+j)*1.9+Math.cos(i*7.1+j*3)*.74)*10)/10,
    }))).flat();
}

export function exampleStatus(index: number) {
  const telemetry = Array.from({length:24}, (_,i) => {
    const batteryPct = Math.round(82-index*7+Math.sin(i*.34)*5);
    return {
      bucket:stamp(60*(23-i)), batteryPct, batteryMv:3100+batteryPct*10,
      uptimeSecs: (i+193+index*28)*3600, channelUtilPct: 5+Math.round(3*Math.cos(i*.68+index)),
      airUtilTxPct: (9+Math.round(4*Math.sin(i*1.3+index)))/10,
    };
  });
  const latest = telemetry[telemetry.length-1]!;
  const uptime = latest.uptimeSecs;
  const status: OwnerStatus = {
    sampled_at:stamp(0), battery_mv:latest.batteryMv, solar_mv:5100, board_temp_c:18.6+index,
    wifi_rssi:-59-index*3, wifi_ssid:'Example network', wifi_uptime_ms:uptime*1000-2000,
    ntp_synced:true, ntp_sync_age_ms:46000, boot_count:3, reset_reason:'Power on',
    max_loop_ms:28, max_loop_at_ms:74000, nodes_heard_24h:peers.length,
    channel_utilization:latest.channelUtilPct, air_util_tx:latest.airUtilTxPct, air_util_rx:3.7,
    last_rx_rssi:peers[0]!.rssi-index*4, last_rx_snr:peers[0]!.snr-index*3, tx_power_dbm:20,
    config_version:'Example v2', config_crc32:null, fs_free_bytes:786432, fs_total_bytes:1048576,
    nvs_free_entries:145, channel_id:1, git_commit:null, boot_epoch:end/1000-uptime,
    mqtt:{broker_uri:'mqtts://example.invalid',broker_username:null,uptime_ms:uptime*1000-8000,
      reconnect_attempts_1h:0,session_status_publishes:568,session_packet_publishes:4532,last_offline_epoch:null},
  };
  const adverts = telemetry.map(({bucket},i)=>({bucket,adverts:4+(i*13+index)%7}));
  return {telemetry, uptime, status, adverts};
}
