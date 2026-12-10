/** Mixed reads and real MQTT ingestion on an explicitly owned local stack. */
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createReadStream, mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import http from 'node:http';
import { realpath, stat } from 'node:fs/promises';
import pg from 'pg';
import WebSocket from 'ws';
import { assertLocalDatabaseUrl, option, requiredOption } from './sampleData.js';
import { replayPairedSoakPackets, replaySampleMqtt } from './replaySampleMqtt.js';
import { buildPacketScopeClause, buildPublicPacketPrivacyClause, buildScopePlaceholders } from '../db/readScope.js';
import { CACHE_POLICY_REGISTRY } from '../cache/policyRegistry.js';
import { boundedCacheMetricLabel } from '../metrics/labels.js';
import { assertOwnedLeanFixture } from './ownedLookupFixture.js';
import { publishFullStackTraffic, readFullStackTraffic } from './fullStackTraffic.js';
import { SoakPacketReceipts, auxiliaryObservationIndex, auxiliarySocketObservations, readReplayInput, resumingPublicSocket, soakSocketUrl, socketCloseDetails, waitForInitialState } from './soakSocket.js';
import { parseReaderFailure, runScheduledReadBursts, summarizeSoakReadLatency } from './soakReadSchedule.js';
import { waitForSoakDrain } from './soakDrain.js';
import { auditSoakWorksetHashes, auditSoakWorksetParents, countSoakWorkset, soakHashArrayParameter, soakWorkset, SOAK_COUNTER_DEADLINE_MS } from './soakWorksetCounts.js';
import { SoakPublication, soakInvocationToken, writeSoakSocketProgress } from './soakPublication.js';

const publication = new SoakPublication();
let failureContext: Record<string, unknown> | undefined;
let failureOutput: string | undefined;

async function main() {
const args = process.argv.slice(2), endpoint = process.env['DATABASE_URL'] ?? '';
assertLocalDatabaseUrl(endpoint);
let guardCompleted=false;
if (!new URL(endpoint).pathname.startsWith('/lookup_')) { await assertOwnedLeanFixture(endpoint); guardCompleted=true; }
const directory = path.resolve(requiredOption(args, 'data-dir'));
const output = path.resolve(requiredOption(args, 'output'));
const base = new URL(option(args, 'base-url') ?? 'http://127.0.0.1:3101');
const metricsUrl = new URL(option(args, 'metrics-url') ?? 'http://127.0.0.1:9093/metrics');
const socketMetrics = option(args, 'socket-metrics-url');
const socketMetricsUrl = socketMetrics ? new URL(socketMetrics) : undefined;
const broker = new URL(option(args, 'broker') ?? 'ws://127.0.0.1:9003');
const envelopeFormat = option(args, 'envelope-format') ?? 'legacy';
if (envelopeFormat !== 'legacy' && envelopeFormat !== 'observer') throw new Error('--envelope-format must be legacy or observer');
for (const url of [base, metricsUrl, broker, ...(socketMetricsUrl ? [socketMetricsUrl] : [])]) {
  if (!['localhost','127.0.0.1','[::1]'].includes(url.hostname)) throw new Error('owned loopback endpoints required');
}
const count = Number(option(args, 'limit') ?? 72000), rate = Number(option(args, 'rate') ?? 30);
const budgetMs = Number(option(args,'budget-ms') ?? 250);
if (!Number.isSafeInteger(count) || count < 30 || count > 108000 || rate !== 30) throw new Error('use 30 packets/s and 30..108000 unique packets');
if (!Number.isFinite(budgetMs)||budgetMs<=0) throw new Error('positive lookup budget required');
const auxiliaryFile = option(args, 'auxiliary-traffic');
const auxiliaryTraffic = auxiliaryFile ? await readFullStackTraffic(auxiliaryFile) : undefined;
const httpWarmup=args.includes('--warmup-reads');
const advisoryLatency = args.includes('--advisory-read-latency');
const productionReads = args.includes('--production-reads');
if (productionReads && (advisoryLatency || budgetMs !== 1000)) throw new Error('production reads require the 1000 ms gate');
const plannedBursts = Math.ceil(count / rate / 5);
let attemptedReads = 0;
const readerSocket = option(args, 'http-reader-socket');
if (readerSocket) {
  if (!auxiliaryTraffic || await realpath(readerSocket) !== path.join(path.dirname(output), 'http-reader/reader.sock')
    || !(await stat(readerSocket)).isSocket()) throw new Error('owned full-stack HTTP reader socket required');
}
async function readHttp(route: string, slot: number): Promise<{status: number; body: Buffer; upstreamFailure?: string}> {
  if (!readerSocket) {
    const response = await fetch(new URL(route,base), {signal:AbortSignal.timeout(15_000)});
    return {status: response.status, body: Buffer.from(await response.arrayBuffer())};
  }
  return new Promise((resolve, reject) => {
    const request = http.get({socketPath: readerSocket, path: route, headers: {'x-owned-reader-slot': String(slot)}, timeout: 15000}, response => {
      const chunks: Buffer[] = []; let bytes = 0;
      response.on('data', (chunk: Buffer) => { bytes += chunk.length; if (bytes > 8*1024*1024) response.destroy(new Error('response budget exceeded')); else chunks.push(chunk); });
      response.once('end', () => {
        const kind = response.headers['x-owned-reader-error'];
        resolve({status: response.statusCode ?? 0, body: Buffer.concat(chunks),
          upstreamFailure: parseReaderFailure(kind)});
      });
      response.once('error', reject);
    });
    request.once('timeout', () => request.destroy(new Error('HTTP reader deadline')));
    request.once('error', reject);
  });
}
if (auxiliaryTraffic) {
  await assertOwnedLeanFixture(endpoint); guardCompleted=true;
  if (envelopeFormat !== 'observer') throw new Error('full-stack auxiliary traffic requires observer envelopes');
  if (auxiliaryTraffic.events.at(-1)!.offsetMs > count / rate * 1000) throw new Error('auxiliary traffic must fit the ACK replay window');
}
const expectedDeltas = { packets: count, paths: count, facts: count, ledger: count };
if (auxiliaryTraffic) for (const key of ['packets', 'paths', 'facts', 'ledger'] as const) {
  expectedDeltas[key] += auxiliaryTraffic.expected.ukmesh[key];
}
const manifest = JSON.parse(await readFile(path.join(directory, 'fixture.json'), 'utf8'));
if (!manifest.synthetic || manifest.count !== count) throw new Error('matching invented fixture required');
const { hashes, expected, socketScope } = await readReplayInput(directory, count, auxiliaryTraffic !== undefined);
const workset=soakWorkset(hashes,auxiliaryTraffic?.ukmeshHashes);
const invocationToken = auxiliaryTraffic ? soakInvocationToken(option(args, 'invocation-token')) : undefined;
if(auxiliaryTraffic){
  const checksum = async (file: string | URL) => {
    const hash = createHash('sha256');
    for await (const chunk of createReadStream(file)) hash.update(chunk);
    return hash.digest('hex');
  };
  // Only the invocation-specific build has separately attested TypeScript sources.
  // Direct source and historical dist callers retain their own module identities.
  const executed = new URL(import.meta.url);
  const mixedBuild = /^\.soak-client-[a-z0-9_]+$/.test(path.basename(path.dirname(path.dirname(executed.pathname))));
  const sourceDigest = (name: string) => checksum(new URL(
    mixedBuild ? '../../src/tools/' + name + '.ts' : './' + name + path.extname(executed.pathname), executed));
  failureContext={guardCompleted,invocationToken,database:decodeURIComponent(new URL(endpoint).pathname.slice(1)),
    dataDirectory:directory,outputDirectory:output,settings:{count,rate},countsScope:workset.countsScope,socketScope,
    toolSha256:await sourceDigest('soakDatabaseLookups'), executableSha256:await checksum(new URL(import.meta.url)),
    helperSha256:{
      publication:await sourceDigest('soakPublication'), counts:await sourceDigest('soakWorksetCounts'),
      socket:await sourceDigest('soakSocket'), readSchedule:await sourceDigest('soakReadSchedule'),
      replay:await sourceDigest('replaySampleMqtt')},inputSha256:{
      fixture:await checksum(path.join(directory,'fixture.json')),packets:await checksum(path.join(directory,'packets.csv.gz')),
      raw:await checksum(path.join(directory,'raw_packets.csv.gz')),auxiliary:await checksum(auxiliaryFile!)}};
  failureOutput=output;
}
const receiver = '0102' + '11'.repeat(30);
const pool = new pg.Pool({ connectionString: endpoint, max: 1, statement_timeout: 30_000 });
const percentile = (values: number[], q: number) => [...values].sort((a,b) => a-b)[Math.ceil(values.length*q)-1] ?? null;
async function scrape(url: URL) {
  const response = await fetch(url, { signal: AbortSignal.timeout(15_000) });
  if (!response.ok) throw new Error(`metrics HTTP ${response.status}`);
  const text = await response.text();
  if (text.length > 2*1024*1024) throw new Error('metrics byte budget exceeded');
  return new Map(text.split('\n').flatMap(line => {
    const match = /^(meshcore_[a-zA-Z0-9_]+(?:\{[^}]*\})?) ([0-9.eE+\-]+)$/.exec(line);
    return match ? [[match[1]!,Number(match[2])]] : [];
  }));
}
async function metrics() {
  const [ingest, socket] = await Promise.all([scrape(metricsUrl), socketMetricsUrl ? scrape(socketMetricsUrl) : undefined]);
  for (const [key, value] of socket ?? []) {
    if (key.startsWith('meshcore_public_live_outcomes_total{')) ingest.set('socket_' + key, value);
  }
  return ingest;
}
async function counts(since?: Date) {
  return countSoakWorkset(queryCounts, workset.hashes, since ? { since } : {});
}
function queryCounts(text:string,values:unknown[]) {
  const config:pg.QueryConfig & {query_timeout:number}= {text, values:values.map(value => Array.isArray(value) ? soakHashArrayParameter(value) : value),
    query_timeout:SOAK_COUNTER_DEADLINE_MS};
  return pool.query(config);
}

const samples: {elapsedMs: number; values: Record<string,number>}[] = [];
const reads: {name: string; ms: number; startElapsedMs: number; slot: number; burstOrdinal: number; status: number; bytes: number; entries: number|null; failureKind: string|null}[] = [];
const receipts = new SoakPacketReceipts(expected);
const auxiliaryObservations = auxiliaryObservationIndex(auxiliarySocketObservations(auxiliaryTraffic));
const publicSockets = productionReads ? [
  resumingPublicSocket(base, expected, 'legacy', Math.floor(count / 3), auxiliaryObservations, recordDelivery),
  resumingPublicSocket(base, expected, 'columns-v1', Math.floor(2 * count / 3), auxiliaryObservations, recordDelivery),
] : [];
let ws: WebSocket | undefined, readWork: Promise<void> | undefined, timer: ReturnType<typeof setInterval> | undefined;
const readController = new AbortController();
let drainReadTimer: ReturnType<typeof setTimeout> | undefined;
let failure: unknown;
let started = performance.now();
// Four small receipts preserve completed work if a later database check fails.
// Delivery is recorded once at the last live frame, rather than after drain SQL.
function recordPhase(phase: keyof SoakPublication['completedPhases'], details: Record<string, unknown>) {
  const receipt = publication.complete(phase, { ...failureContext, at: new Date().toISOString(),
    elapsedMs: performance.now() - started, countsScope: workset.countsScope, socketScope,
    publicationStarted: publication.publicationStarted, ...details });
  mkdirSync(output, { recursive: true });
  writeFileSync(path.join(output, `phase-${phase}.json`), JSON.stringify(receipt, null, 2) + '\n', { mode: 0o600 });
}
function recordDelivery() {
  if (publication.completedPhases.delivery || receipts.size !== count || publicSockets.some(client => !client.complete)) return;
  const publicSocketReceipts = publicSockets.map(client => client.snapshot());
  recordPhase('delivery', { passed: receipts.duplicates === 0 && (!productionReads || receipts.outOfOrder === 0)
    && publicSocketReceipts.every(client => client.passed), wsPackets: receipts.size, wsDuplicates: receipts.duplicates,
    wsOutOfOrder: receipts.outOfOrder, expectedPackets: count, publicSocketReceipts });
}
try {
  for (let index=0; index<hashes.length; index+=3000) {
    const existing = await pool.query('SELECT 1 FROM mesh.packets WHERE packet_hash=ANY($1::text[]) LIMIT 1',[hashes.slice(index,index+3000)]);
    if (existing.rows.length) throw new Error('fixture hashes already present; generate a different --sequence-start');
  }
  const node = (await pool.query(`SELECT node_id,name FROM core.node_identity_nodes WHERE name NOT LIKE '%🚫%'
    AND role=2 AND lat BETWEEN 5 AND 90 AND network='ukmesh' ORDER BY advert_count DESC,node_id LIMIT 1`)).rows[0];
  const publicNetwork = 'ukmesh';
  const packetScope = buildScopePlaceholders(1, publicNetwork);
  const packet = (await pool.query<{ packet_hash: string }>(`SELECT p.packet_hash FROM mesh.packets p
    WHERE TRUE
      ${buildPacketScopeClause(packetScope, 'p', publicNetwork)}
      ${buildPublicPacketPrivacyClause('p')}
    ORDER BY p.time DESC,p.packet_hash LIMIT 1`, packetScope.params)).rows[0];
  const observer = (await pool.query(`SELECT p.rx_node_id FROM mesh.packets p
    WHERE p.src_node_id IS NOT NULL AND p.rx_node_id IS NOT NULL AND p.time > NOW() - INTERVAL '7 days'
      AND p.network = 'ukmesh'
      AND COALESCE(NULLIF(p.topic_prefix, ''), split_part(p.topic, '/', 1)) <> 'meshcore-test'
      ${buildPublicPacketPrivacyClause('p')}
    GROUP BY p.rx_node_id ORDER BY count(*) DESC, p.rx_node_id LIMIT 1`)).rows[0];
  if (!node || !packet || !observer) throw new Error('retained public lookup fixture required');
  const routes = [
    ['map','/api/nodes/map?network=ukmesh'],
    ['search','/api/nodes/map?network=ukmesh&q='+encodeURIComponent(node.name)],
    ['missing-search','/api/nodes/map?network=ukmesh&q=zz_lookup_missing_zz'],
    ['observer-map','/api/nodes/map?network=ukmesh&observer='+observer.rx_node_id],
    ['history',`/api/nodes/${receiver}/history?network=ukmesh&hours=24`],
    ['packet',`/api/packets/${packet.packet_hash}?network=ukmesh`],
    ['feed','/api/packets/recent?network=ukmesh&fields=slim&limit=200'],
    ['links',`/api/nodes/${node.node_id}/links?network=ukmesh`],
  ];
  publication.stage='baseline-counts';
  const before = await counts(), beforeMetrics = await metrics();
  // The auxiliary manifest deliberately gives each channel message two observers.
  const auditWorkset = () => auditSoakWorksetHashes(queryCounts, workset.hashes, workset.ackHashes,
    auxiliaryTraffic?.channelHashes ?? []);
  const { lsn: walBefore, at: commitWindowStart } = (await pool.query<{ lsn: string; at: Date }>(
    'SELECT pg_current_wal_lsn()::text lsn, clock_timestamp() AS at')).rows[0]!;
  publication.stage='websocket-readiness';
  const socket = soakSocketUrl(base,socketScope);
  ws = new WebSocket(socket,{origin:'http://127.0.0.1:5173'});
  let wsErrors = 0, wsUnexpectedCloses=0, wsCloseCode: number|null=null, wsCloseReason='', wsOpened=false;
  ws.on('open',()=>{wsOpened=true;});
  ws.on('close',(code,reason)=>{wsUnexpectedCloses++;wsCloseCode=code;wsCloseReason=socketCloseDetails(code,reason).reason;});
  ws.on('error',()=>{ wsErrors++; });
  ws.on('message',bytes=>{
    try {
      receipts.receive(bytes);
      recordDelivery();
    } catch {wsErrors++;}
  });
  await Promise.all([waitForInitialState(ws), ...publicSockets.map(client => client.connect())]);
  started=performance.now();
  let lastBackground=0, metricsFailures=0, measuredBurstOrdinal=0;
  const warmupReads: typeof reads = [];
  const readBurst=async(target=reads,measureMetrics=true, burstOrdinal=measureMetrics?++measuredBurstOrdinal:0)=>{
    const selected=routes.map(route=>[...route]);
    if (productionReads ? (burstOrdinal > 0 && burstOrdinal % 12 === 0) : performance.now()-started-lastBackground>=60_000) {
      selected[selected.length-1]=['background-charts','/api/stats/charts?network=ukmesh'];
      lastBackground=performance.now()-started;
    }
    // Eight total HTTP slots, including background work; no overlapping bursts.
    await Promise.all(selected.map(async ([name,route],slot)=>{
      const at=performance.now(); let status=0,bytes=0,entries: number|null=null;
      let failureKind: string|null = null;
      if (measureMetrics) attemptedReads++;
      try {
        const response=await readHttp(route!,slot);
        status=response.status;
        const body=response.body; bytes=body.byteLength;
        if (bytes>8*1024*1024) throw new Error('response budget exceeded');
        if (status !== 200) {
          failureKind = response.upstreamFailure ?? 'http-status';
        } else {
          failureKind = 'invalid-json';
          const value = JSON.parse(body.toString());
          entries = Array.isArray(value) ? value.length : Array.isArray(value?.nodes) ? value.nodes.length : null;
          failureKind = null;
        }
      } catch (error) {
        const e = error as NodeJS.ErrnoException;
        if (e.name === 'TimeoutError' || e.message === 'HTTP reader deadline') failureKind = 'timeout';
        else if (e.message === 'response budget exceeded') failureKind = 'body-limit';
        else if (e.code === 'ECONNRESET' && e.message === 'aborted') failureKind = 'incomplete-response';
        else failureKind ??= 'connection';
      }
      const ended=performance.now();
      target.push({name:name!,ms:productionReads && measureMetrics ? ended-started-(burstOrdinal-1)*5000 : ended-at,startElapsedMs:at-started,slot,burstOrdinal,status,bytes,entries,failureKind});
    }));
    if (!measureMetrics) return;
    try {
      const values=await metrics();
      samples.push({elapsedMs:performance.now()-started,values:Object.fromEntries([...values].filter(([key])=>
        /resident_memory|heap_size_used|eventloop|queue_depth|mqtt_ingest_active|cache_entries|cache_bytes|mqtt_dedup_entries|mqtt_pre_resolve_history_entries|mqtt_post_persist_inflight|mqtt_broker_store|public_live_outcomes|mqtt_ingest_outcomes|mqtt_intake_deliveries|mqtt_wire_ack_duration_seconds_count/.test(key)))});
    } catch { metricsFailures++; }
  };
  publication.stage='http-warmup';
  if (httpWarmup) await readBurst(warmupReads,false);
  const warmupMs=httpWarmup?performance.now()-started:0;
  const warmupPassed=!httpWarmup || (warmupReads.length===8 && warmupReads.every(row=>row.status===200 && !row.failureKind));
  if (httpWarmup) {
    await mkdir(output,{recursive:true});
    await writeFile(path.join(output,'warmup.json'),JSON.stringify({at:new Date().toISOString(),
      passed:warmupPassed,measured:false,concurrency:8,elapsedMs:warmupMs,socketScope,checks:warmupReads},null,2)+'\n');
    if (!warmupPassed) throw new Error('full-stack route warmup failed; see warmup.json');
  }
  started=performance.now();
  if (productionReads) {
    readWork = runScheduledReadBursts(started, 5000, plannedBursts,
      ordinal => readBurst(reads, true, ordinal), readController.signal).catch(error => {
      if (!readController.signal.aborted) failure = error;
    });
  } else {
    timer=setInterval(()=>{ if (!readWork) readWork=readBurst().finally(()=>{readWork=undefined;}); },5000);
  }
  let acknowledgedMs=0,drained=false,drainElapsedMs=0,auxiliaryAcknowledgements=0;
  const auxiliaryController = new AbortController();
  let auxiliaryWork: Promise<void> | undefined;
  let drainStarted: number | undefined;
  const readDemand = () => ({ scheduled: plannedBursts * 8, attempted: attemptedReads, completed: reads.length });
  // The final SQL audit can time out after a failed drain. Retain the live
  // connection and sampled broker counters with the timed drain receipt.
  const drainEvidence = () => ({
    ...(productionReads ? { readDemand: readDemand(), latency: summarizeSoakReadLatency(reads) } : {}),
    wsDuplicates: receipts.duplicates, wsPackets: receipts.size, wsMissingCount: count - receipts.size,
    wsErrors, unexpectedCloses: wsUnexpectedCloses, closeCode: wsCloseCode,
    publicSocketReceipts: publicSockets.map(client => client.snapshot()),
    liveStageSample: Object.fromEntries(Object.entries(samples.at(-1)?.values ?? {})
      .filter(([key]) => /public_live_outcomes|mqtt_wire_ack_duration_seconds_count|mqtt_intake_deliveries|mqtt_ingest_outcomes/.test(key))
      .map(([key, value]) => [key, value - (beforeMetrics.get(key) ?? 0)])),
    brokerDropsBefore: beforeMetrics.get('meshcore_mqtt_broker_store{kind="dropped"}') ?? null,
    brokerDropsLastSample: samples.at(-1)?.values['meshcore_mqtt_broker_store{kind="dropped"}'] ?? null,
  });
  try {
    if (auxiliaryTraffic) await mkdir(output, { recursive: true });
    publication.begin(); // BEFORE either publisher can send, even if its promise later rejects.
    auxiliaryWork = auxiliaryTraffic ? publishFullStackTraffic(auxiliaryTraffic, broker.href, auxiliaryController.signal)
      .then(sent => { auxiliaryAcknowledgements = sent; publication.auxiliaryPublished=sent; }) : undefined;
    const recordSocketProgress = (acknowledged: number, publishErrors: number) => {
      if (!invocationToken) return;
      writeSoakSocketProgress(output, invocationToken, count, acknowledged, publishErrors, [
        { format: 'scoped', received: receipts.size, duplicates: receipts.duplicates,
          outOfOrder: receipts.outOfOrder, errors: wsErrors, unexpectedCloses: wsUnexpectedCloses },
        ...publicSockets.map(client => client.snapshot()),
      ], productionReads ? { scheduled: plannedBursts * 8, attempted: attemptedReads, reads } : undefined);
    };
    const ackWork = auxiliaryTraffic
      ? replayPairedSoakPackets(directory, broker, count, rate, recordSocketProgress)
      : replaySampleMqtt(['--data-dir',directory,'--limit',String(count),'--speed',String(rate),'--broker',broker.href,'--qos','1',
        '--envelope-format',envelopeFormat]);
    await Promise.all([auxiliaryWork, ackWork.then(()=>{publication.ackPublished=count;})]);
    drainStarted = performance.now();
    acknowledgedMs=drainStarted-started;
    if (productionReads) drainReadTimer = setTimeout(() => readController.abort(), 120_000).unref();
    recordPhase('publication', { passed: true, acknowledgedMs, ackPublished: publication.ackPublished,
      auxiliaryPublished: publication.auxiliaryPublished });
    publication.stage='drain';
    // Publication has completed. Let the last mixed read burst settle inside
    // the same drain deadline before starting the exact reconciliation.
    clearInterval(timer);
    timer = undefined;
    ({drained,drainElapsedMs}=await waitForSoakDrain({
      count, acknowledgedAt: drainStarted, seenCount: () => Math.min(receipts.size, ...publicSockets.map(client => client.received)),
      metrics: async () => { await readWork; return metrics(); },
      verifyCommit: async () => {
        const audit = await auditSoakWorksetParents(queryCounts, workset.hashes, workset.ackHashes,
          auxiliaryTraffic?.channelHashes ?? [], commitWindowStart);
        return publicSockets.every(client => client.complete) && audit.mismatchCount === 0
          && (Object.keys(expectedDeltas) as (keyof typeof expectedDeltas)[]).every(key =>
            audit.totals[key] === expectedDeltas[key]);
      },
    }));
    recordPhase('drain', { passed: drained, drainElapsedMs, ...drainEvidence() });
  } catch (error) {
    failure=error; readController.abort(); auxiliaryController.abort();
    if (auxiliaryWork) await auxiliaryWork.catch(() => undefined);
    if (drainStarted !== undefined && !publication.completedPhases.drain) {
      recordPhase('drain', { passed: false, drainElapsedMs: performance.now() - drainStarted,
        ...drainEvidence(), error: { name: error instanceof Error ? error.name : 'Error' } });
    }
  }
  finally { clearInterval(timer);timer=undefined;clearTimeout(drainReadTimer);readController.abort();await readWork; }
  publication.stage='final-verification';
  // The packet writer assigns observation time on this VM after publication.
  // The independent audit below still searches all partitions for these hashes.
  const after=await counts(commitWindowStart), afterMetrics=await metrics();
  publication.stage='independent-final-hash-audit';
  const audit = await auditWorkset();
  const independentAudit = { kind: 'independent-owned-packet-hash-workset-v2', sha256: workset.countsScope.sha256,
    ...audit, passed: audit.mismatchCount === 0
      && (Object.keys(after) as (keyof typeof after)[]).every(key => after[key] === audit.totals[key]) };
  recordPhase('reconciliation', { passed: independentAudit.passed &&
    (Object.keys(expectedDeltas) as (keyof typeof expectedDeltas)[]).every(key => after[key] - before[key] === expectedDeltas[key]),
    before, after, expectedDeltas, independentAudit });
  const elapsedMs=performance.now()-started;
  const walBytes=Number((await pool.query('SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),$1)::text bytes',[walBefore])).rows[0].bytes);
  const deltas=Object.fromEntries(Object.entries(after).map(([key,value])=>[key,value-before[key as keyof typeof before]]));
  const failures=reads.filter(row=>row.status!==200 || row.failureKind !== null);
  const latency = summarizeSoakReadLatency(reads);
  const badOutcomes=[...afterMetrics].filter(([key,value])=>/mqtt_ingest_outcomes_total/.test(key)
    && /failure|quarantined|invalid|rejected/.test(key) && value>(beforeMetrics.get(key)??0));
  const dropped=[...afterMetrics].filter(([key,value])=>/post_persist_dropped_total/.test(key) && value>(beforeMetrics.get(key)??0));
  const dedupMaximum=Math.max(0,...samples.flatMap(sample=>Object.entries(sample.values)
    .filter(([key])=>key.startsWith('meshcore_mqtt_dedup_entries')).map(([,value])=>value)));
  const cacheViolations: {key:string;value:number;limit:number}[]=[];
  for (const policy of CACHE_POLICY_REGISTRY.filter(policy=>policy.disposition==='bounded-cache')) {
    const label=boundedCacheMetricLabel(policy.name);
    for (const [metric,limit] of [['entries',policy.maxEntries],['bytes',policy.maxWeight]] as const) {
      if (limit===undefined) continue;
      const key=`meshcore_cache_${metric}{cache="${label}"}`;
      const value=Math.max(0,...samples.map(sample=>sample.values[key]??0));
      if (value>limit) cacheViolations.push({key,value,limit});
    }
  }
  // Compare the low-water marks after warmup, allowing GC/allocator variation.
  // A short smoke reports bounds; a full run must also show a stable plateau.
  const memoryKeys=[...new Set(samples.flatMap(sample=>Object.keys(sample.values)))]
    .filter(key=>/resident_memory_bytes$|heap_size_used_bytes$/.test(key));
  const memory=memoryKeys.map(key=>{
    const values=samples.map(sample=>sample.values[key]).filter((value):value is number=>value!==undefined);
    const middle=samples.filter(sample=>sample.elapsedMs>=elapsedMs*.5&&sample.elapsedMs<elapsedMs*.75)
      .map(sample=>sample.values[key]).filter((value):value is number=>value!==undefined);
    const final=samples.filter(sample=>sample.elapsedMs>=elapsedMs*.75)
      .map(sample=>sample.values[key]).filter((value):value is number=>value!==undefined);
    const middleLow=percentile(middle,.1),finalLow=percentile(final,.1),maximum=Math.max(0,...values);
    const growth=middleLow===null||finalLow===null?null:finalLow-middleLow;
    const plateau=count<72000||(growth!==null&&growth<=Math.max(64*1024*1024,(middleLow??0)*.2));
    return {key,maximum,middleLow,finalLow,growth,plateau,withinBound:maximum<=1024*1024*1024};
  });
  const memoryPassed=memory.length===2&&memory.every(value=>value.plateau&&value.withinBound);
  const readLatencyPassed = latency.filter(row => productionReads || row.name !== 'background-charts')
    .every(row => (row.p95Ms ?? Infinity) <= budgetMs);
  const brokerDroppedKey = 'meshcore_mqtt_broker_store{kind="dropped"}';
  const drops = [beforeMetrics.get(brokerDroppedKey), ...samples.map(row => row.values[brokerDroppedKey]),
    afterMetrics.get(brokerDroppedKey)].filter((value): value is number => value !== undefined);
  const brokerDropCheck = { observed: drops.length >= 2, first: drops[0] ?? null, last: drops.at(-1) ?? null,
    unchanged: drops.length >= 2 && drops.every(value => value === drops[0]) };
  const publicSocketReceipts = publicSockets.map(client => client.snapshot());
  const missing: { index: number; hash: string }[] = [];
  if (receipts.size < count) {
    for (const [index, hash] of hashes.entries()) {
      if (!receipts.has(hash)) missing.push({index, hash});
      if (missing.length === 20) break;
    }
  }
  const passed=publicSocketReceipts.every(client => client.passed) && !failure&&drained&&independentAudit.passed&&Object.entries(deltas).every(([key,value])=>value===expectedDeltas[key as keyof typeof expectedDeltas])
    && (!auxiliaryTraffic || (auxiliaryAcknowledgements===auxiliaryTraffic.events.length && brokerDropCheck.unchanged))
    && failures.length===0 && metricsFailures===0 && wsErrors===0 && receipts.duplicates===0 && wsUnexpectedCloses===0 && wsOpened && receipts.size===count
    && badOutcomes.length===0 && dropped.length===0 && dedupMaximum<=50_000
    && cacheViolations.length===0 && memoryPassed
    && (!productionReads || (receipts.outOfOrder === 0 && attemptedReads === plannedBursts * 8 && reads.length === attemptedReads))
    && (advisoryLatency || readLatencyPassed);
  await mkdir(output,{recursive:true});
  await writeFile(path.join(output,'soak.json'),JSON.stringify({version:1,at:new Date().toISOString(),passed,phase:'complete',
    publicationStarted:publication.publicationStarted,guardCompleted,countsScope:workset.countsScope,socketScope,independentAudit,
    ...(failureContext?{invocationToken:failureContext.invocationToken,inputSha256:failureContext.inputSha256,
      toolSha256:failureContext.toolSha256,executableSha256:failureContext.executableSha256,helperSha256:failureContext.helperSha256}:{}),
    commit:execFileSync('git',['rev-parse','HEAD'],{encoding:'utf8'}).trim(),
    diffSha256:createHash('sha256').update(execFileSync('git',['diff','HEAD'])).digest('hex'),
    settings:{count,rate,budgetMs,httpConcurrency:8,readIntervalMs:5000,backgroundIntervalMs:60000,fixture:manifest,envelopeFormat,
      httpTransport:readerSocket?'owned-backend-namespace-8-loopback-clients':'direct',httpWarmup},
    elapsedMs,acknowledgedMs,warmupMs,warmupReads,drained,drainElapsedMs,before,after,deltas,expectedDeltas,commitWindowStart,
    auxiliaryTraffic:auxiliaryTraffic?{seed:auxiliaryTraffic.seed,cycles:auxiliaryTraffic.cycles,
      intervalMs:auxiliaryTraffic.intervalMs,expected:auxiliaryTraffic.expected,auxiliaryAcknowledgements}:null,
    walBytes,walBytesPerPacket:walBytes/count,
    wsPackets:receipts.size,wsMissingCount:count-receipts.size,
    wsMissing:missing,
    wsDuplicates:receipts.duplicates,wsOutOfOrder:receipts.outOfOrder,wsErrors,publicSocketReceipts,socketReadiness:{opened:wsOpened,initialState:true,unexpectedCloses:wsUnexpectedCloses,closeCode:wsCloseCode,closeReason:wsCloseReason},
    metricsFailures,dedupMaximum,cacheViolations,memory,memoryPassed,latency,
    brokerDropCheck, readLatency: { budgetMs, passed: readLatencyPassed, advisory: advisoryLatency },
    ...(productionReads ? { readDemand: readDemand() } : {}),
    reads,failures,badOutcomes,dropped,
    beforeMetrics:Object.fromEntries(beforeMetrics),afterMetrics:Object.fromEntries(afterMetrics),samples,
    error:failure instanceof Error?failure.message:failure?String(failure):null},null,2)+'\n');
  console.log(JSON.stringify({passed,elapsedMs,deltas,wsPackets:receipts.size,httpFailures:failures.length,output}));
  if (!passed) throw new Error('mixed lookup/ingest qualification failed; see saved evidence');
} finally { if(timer)clearInterval(timer);clearTimeout(drainReadTimer);readController.abort();await readWork;for (const client of publicSockets) client.stop();ws?.terminate();await pool.end(); }

}

main().catch(async(error:unknown)=>{
  if(failureContext&&failureOutput){
    try{
      await mkdir(failureOutput,{recursive:true});
      await writeFile(path.join(failureOutput,'failure.json'),JSON.stringify(publication.failure(failureContext,error),null,2)+'\n',{flag:'wx',mode:0o600});
    }catch(receiptError){console.error('[soak] failure receipt unavailable',receiptError instanceof Error?receiptError.message:String(receiptError));}
  }
  console.error(error instanceof Error?error.message:String(error));process.exitCode=1;
});
