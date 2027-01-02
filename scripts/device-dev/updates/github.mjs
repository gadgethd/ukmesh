import { boards, compareVersions, releaseNumber, sha256, validCatalog, verifyUpgrade, isReviewed, reviewedDigests, tableHash } from '../../../frontend/src/features/mcrs/release.mjs';
const repository = 'neilalexander/mcrs';
const api = 'https://api.github.com/repos/' + repository;
const releases = 'https://github.com/' + repository + '/releases';
const cdns = new Set(['https://release-assets.githubusercontent.com', 'https://objects.githubusercontent.com']);
const partitionCsv = 'd544071d64a5a2c0b4a8646ad8155e444b5fd3cb1bbfa541a0de0470578b653a';

// No incoming URL, user credentials or device identifier is forwarded to GitHub.
// Bound both actual bytes and download time, including the asset CDN redirect.
export async function download(url, limit, accept = '*/*', asset = false) {
  const opts = {
    headers: { 'User-Agent': 'UKMesh-DEV-firmware-cache/1.0', Accept: accept },
    redirect: 'manual', signal: AbortSignal.timeout(45_000),
  };
  let response = await fetch(url, opts);
  if (asset && [301,302,303,307,308].includes(response.status)) {
    await response.body?.cancel();
    const dest = new URL(response.headers.get('location'));
    if (!cdns.has(dest.origin) || dest.username || dest.password) throw new Error('Unexpected asset redirect');
    response = await fetch(dest, opts);
  }
  if (response.status !== 200 || Number(response.headers.get('content-length')) > limit) {
    await response.body?.cancel();
    throw new Error('Download rejected for ' + new URL(url).pathname + ' (HTTP ' + response.status + ')');
  }
  const chunks = [];
  let size = 0;
  for await (const chunk of response.body) {
    size += chunk.length;
    if (size > limit) throw new Error('Oversized download');
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

export async function latestRelease(current, get = download) {
  let release;
  try { release = JSON.parse(await get(api + '/releases/latest', 1024 * 1024, 'application/vnd.github+json')); }
  catch (error) {
    // The official stable-tag redirect is useful for display during rate
    // limiting. It can never nominate a binary or replace a reviewed snapshot.
    if (get!==download || reviewedDigests.length) throw error;
    const response = await fetch(releases+'/latest',{redirect:'manual',signal:AbortSignal.timeout(15_000)});
    await response.body?.cancel();
    const location=response.headers.get('location') ?? '';
    const stable=location.slice((releases+'/tag/v').length);
    if (![301,302,307,308].includes(response.status) || location!==releases+'/tag/v'+stable ||
        releaseNumber(stable)!==stable || compareVersions(stable,'0.3.2')<0) throw error;
    return {latest:stable,catalog:null,files:{}};
  }
  const tag = release.tag_name;
  const version = typeof tag === 'string' && tag.startsWith('v') ? tag.slice(1) : '';
  if (release.draft !== false || release.prerelease !== false || releaseNumber(version) !== version ||
      release.html_url !== releases + '/tag/' + tag || !Array.isArray(release.assets)
      || compareVersions(version, '0.3.2') < 0) throw new Error('Expected a stable MCRS release');
  const unchanged = {latest:version,catalog:current?.catalog ?? null,files:current?.files ?? {}};
  if (!reviewedDigests.length) return {latest:version,catalog:null,files:{}};
  if (current?.catalog && compareVersions(version, current.catalog.version) < 0) throw new Error('Refusing an older release');

  const commit = (await get(api + '/commits/' + tag, 128, 'application/vnd.github.sha')).toString().trim();
  const catalog = { version, commit, build: version + '+' + commit.slice(0,8), brokerVerification:true, usbEnrollment:true,
    layoutSha256:tableHash, format:'esp32s3-app', images:{} };
  const urls = {};
  for (const {id,model} of boards) {
    const name = 'mcrs-' + id + '-' + tag + '-upgrade.bin';
    const matches = release.assets.filter(a => a.name === name);
    const asset = matches[0];
    urls[id] = releases + '/download/' + tag + '/' + name;
    if (matches.length !== 1 || asset.state !== 'uploaded' || asset.browser_download_url !== urls[id]
        || !/^sha256:[0-9a-f]{64}$/.test(asset.digest)) throw new Error('Missing or invalid asset for ' + id);
    catalog.images[id] = { model, bytes: asset.size, sha256: asset.digest.slice(7) };
  }
  // The following projection is only a proposed manifest. Flags alone never
  // qualify a release. A reviewed digest must bind all of it before any fetch.
  if (!validCatalog(catalog) || !await isReviewed(catalog)) {
    if (version===current?.catalog?.version) throw new Error('Release changed');
    return unchanged;
  }
  if (version === current?.catalog?.version) {
    if (current.catalog.commit !== commit || boards.some(({id}) => {
      const prev = current.catalog.images[id], next = catalog.images[id];
      return prev.sha256 !== next.sha256 || prev.bytes !== next.bytes;
    })) throw new Error('Refusing a changed release under the same tag');
    return unchanged;
  }

  // An incompatible storage or partition change needs a migration review.
  // Fetch source as text only, pinned to the release commit. Never run it.
  const raw = 'https://raw.githubusercontent.com/' + repository + '/' + commit + '/';
  const partitions = await get(raw + 'platform/esp32/partitions.csv', 4096);
  const config = (await get(raw + 'repeater/src/app/config.rs', 512 * 1024)).toString();
  if (await sha256(partitions) !== partitionCsv || !config.includes('APP_CONFIG_KEY: &str = "app.conf"')
      || !config.includes('APP_CONFIG_TEXT_VERSION: u8 = 1;')) throw new Error('MCRS storage layout needs review');
  const client = (await get(raw + 'repeater/src/app/mqtt/client.rs', 256 * 1024)).toString();
  const cli=(await get(raw+'repeater/src/app/cli.rs',512*1024)).toString();
  const tls=(await get(raw+'repeater/src/app/mqtt/tls.rs',256*1024)).toString();
  if (!cli.includes('UKMesh MQTT enrollment v1:') || !cli.includes('mqtt_enroll') ||
      !client.includes('webpki_roots::TLS_SERVER_ROOTS') || client.includes('UnsecureProvider') ||
      !['verify_for_usage(', 'verify_is_valid_for_subject_name(', 'cert.verify_signature('].every(call=>tls.includes(call))) {
    throw new Error('Signing and TLS require review');
  }
  const files = {};
  for (const board of boards) {
    const id = board.id;
    const data = await get(urls[id], catalog.images[id].bytes, 'application/octet-stream', true);
    if (!await verifyUpgrade(data, board, catalog)) throw new Error('Invalid MCRS upgrade for ' + id);
    files[id] = data;
  }
  return { latest:version,catalog,files };
}
