'use strict';
// Used by check-observers.sh inside the disposable broker network namespace.
// Five distinct transmissions per 62 or 620 receptions. The route changes with the
// receiver without changing the wire UID. Never print the frames or topics.
const assert = require('node:assert/strict');
const {createHash, randomBytes} = require('node:crypto');
const {setTimeout: wait} = require('node:timers/promises');
const {once} = require('node:events');
const mqtt = require('mqtt');

const total = Number(process.env.TEST_STORAGE_OBSERVATIONS);
const speed = Number(process.env.TEST_STORAGE_RATE);
const mixed = process.env.TEST_STORAGE_MIXED === '1';
const scale = Number(process.env.TEST_STORAGE_OBSERVER_SCALE ?? 1);
const group = 62 * scale;
const receivers = 58 * scale;
assert(process.env.UKMESH_STORAGE_TEST==='isolated-observer-replay');
assert(scale === 1 || scale === 10);
assert(Number.isSafeInteger(total) && total % group === 0 && total >= group && total <= 620000);
assert(Number.isSafeInteger(speed) && speed >= 1 && speed <= 500);
const nonce = randomBytes(16).toString('hex');
const hex = s => createHash('sha256').update(nonce + ':' + s).digest('hex').toUpperCase();
const expected = [];
const telemetry = [];
function digestOf(values) {
  // Stream the sorted fingerprints to avoid a second, potentially 40 MB,
  // concatenated copy in the bounded publisher process.
  const digest = createHash('sha256');
  for (const fingerprint of values.sort()) digest.update(fingerprint);
  return digest.digest('hex');
}
const clock = Date.now();
function frame(i) {
  const packet = Math.floor(i*5/group);
  // Positions 1, 3 and 5 share the same one-byte path and receiver.
  // 1 -> 3 changes only the timestamp, 3 -> 5 only the radio values.
  // The displaced receivers return at positions receivers+1 and receivers+3.
  const position = i % group;
  const receiverIndex = position === 1 || position === 3 ? i - position + 5 : i;
  const receiver = hex('receiver-' + (receiverIndex%receivers));
  const signalIndex = position === 3 ? i - 2 : i;
  const timestamp = new Date(clock + (position === 5 ? i - 2 : i)).toISOString();
  const width = i%10===0 ? 2 : 1;
  const hops = receiver.slice(0,width*2) + hex('relay-' + packet).slice(0,width*2);
  const payload = '11AABB' + hex('msg-' + packet) + hex('body-' + packet);
  const raw = '15' + (width===2 ? '42':'02') + hops + payload;
  const topic = 'meshcore/ZZZ/'+receiver+'/packets';
  const rssi = -85-(signalIndex%20), snr = (signalIndex%15)-6;
  const path = hops.slice(0,width*2)+','+hops.slice(width*2);
  expected.push(createHash('sha256').update([receiver,topic,raw,rssi,snr,2,width,path].join('|')).digest('hex'));
  return { topic, receiver,
    value: JSON.stringify({type:'PACKET',timestamp,origin_id:receiver,
      raw,direction:'rx',packet_type:'5',route_type:'1',hop_count:'2',path_hash_size_bytes:String(width),
      RSSI:rssi,SNR:snr}) };
}

async function status(client, p, i) {
  const time = Date.now();
  const stats = { battery_mv: 3800 + i%100, uptime_secs: 50000 + i };
  const body = JSON.stringify({type:'STATUS', timestamp:new Date(time).toISOString(),
    origin_id:p.receiver, status:'online', stats});
  const topic = p.topic.replace(/\/packets$/, '/status');
  telemetry.push(createHash('sha256').update(
    [p.receiver,time,stats.battery_mv,stats.uptime_secs,'online'].join('|')).digest('hex'));
  await client.publishAsync(topic,body,{qos:1});
  if(i%1000===0) await client.publishAsync(topic,body,{qos:1});
}

async function publish() {
  const client=mqtt.connect('mqtt://127.0.0.1:1883',{clean:true,reconnectPeriod:0,connectTimeout:5000});
  try {
    await once(client,'connect');
    const started=performance.now(), epoch=Date.now();
    console.log(JSON.stringify({started:epoch,total,speed,receivers}));
    let sent=0,extra=0;
    while(sent < total) {
      const delay=started + (1000*sent/speed) - performance.now();
      if(delay>0) await wait(delay);
      const p=frame(sent);
      if (mixed) await status(client, p, sent);
      await client.publishAsync(p.topic,p.value,{qos:1});
      if(sent%1000===0) {
        await client.publishAsync(p.topic,p.value,{qos:1});
        ++extra;
      }
      ++sent;
      if(sent%6200===0) console.log(JSON.stringify({sent,extra,elapsedMs:Math.round(performance.now()-started)}));
    }
    const elapsedMs=Math.round(performance.now()-started);
    const ended = Date.now();
    console.log(JSON.stringify({started:epoch,sent,extra,elapsedMs,ended,rate:sent*1000/elapsedMs,
      digest:digestOf(expected),statusDigest:digestOf(telemetry),statuses:telemetry.length,
      statusRetries:mixed ? extra : 0}));
  } finally { client.end(true); }
}
publish().catch(e=>{ console.error(e.message);process.exitCode=1; });
