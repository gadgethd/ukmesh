// Shared by the release cache and the browser. Only a stable MCRS app
// image for one of our supported boards can enter the USB update path.
export const boards = [
  {id:'heltec-v4', name:'Heltec WiFi LoRa 32 V4', model:'Heltec V4', flashSize:'16MB'},
  {id:'heltec-v3', name:'Heltec WiFi LoRa 32 V3', model:'Heltec V3', flashSize:'8MB'},
  {id:'heltec-wsl3', name:'Heltec Wireless Stick Lite V3', model:'Heltec Wireless Stick Lite V3', flashSize:'8MB'},
];

export const tableHash = '97fed13d4564430ff635b034019dd447c4a3f04185e625c5c04495a398e68639';
// Deliberately empty until an application-only release passes the DEV review.
// Both the browser and the discovery worker independently enforce these pins.
export const reviewedDigests = Object.freeze([]);

export const slotSize = 0x200000;
export const probeSize = 0x20000;
const number = /^(0|[1-9]\d{0,5})\.(0|[1-9]\d{0,5})\.(0|[1-9]\d{0,5})$/;
const hash = /^[0-9a-f]{64}$/;
const decoder = new TextDecoder('latin1');

export function releaseNumber(build) {
  if (typeof build !== 'string' || build.length > 31) return null;
  // MCRS puts the git revision after '+'. Never order releases by that
  // revision or treat a prerelease / dirty development build as stable.
  const value = build.replace(/\+[0-9a-f]{7,16}$/, '');
  return number.test(value) ? value : null;
}

export function compareVersions(a, b) {
  const left = releaseNumber(a), right = releaseNumber(b);
  if (!left || !right) throw new Error('Invalid release number');
  const x = left.split('.').map(Number), y = right.split('.').map(Number);
  return Math.sign(x[0] - y[0] || x[1] - y[1] || x[2] - y[2]);
}

export function validCatalog(catalog) {
  return Boolean(catalog && typeof catalog.version === 'string' && number.test(catalog.version)
    && releaseNumber(catalog.build) === catalog.version
    && /^[0-9a-f]{40}$/.test(catalog.commit)
    && catalog.build === catalog.version + '+' + catalog.commit.slice(0, 8)
    && catalog.brokerVerification === true && catalog.usbEnrollment === true
    && catalog.layoutSha256 === tableHash && catalog.format === 'esp32s3-app'
    && boards.every(({id}) => {
      const image = catalog.images?.[id];
      return image?.model===boards.find(b=>b.id===id).model && Number.isInteger(image?.bytes) && image.bytes > probeSize && image.bytes <= slotSize
        && image.bytes % 16 === 0 && hash.test(image.sha256);
    }));
}

export const hex = bytes => Array.from(bytes, value => value.toString(16).padStart(2, '0')).join('');
export const sha256 = async bytes => hex(new Uint8Array(await crypto.subtle.digest('SHA-256', bytes)));

export function matchesApp(header, board, build) {
  if (!boards.includes(board) || header.length < probeSize) return false;
  // ESP32-S3 image, with the MCRS application descriptor immediately after
  // the 24-byte image header and the first 8-byte segment header.
  const view = new DataView(header.buffer, header.byteOffset, header.byteLength);
  const field = offset => decoder.decode(header.subarray(offset, offset + 32)).split('\0')[0];
  if (header[0] !== 0xe9 || header[1] < 1 || header[1] > 16 || view.getUint16(12, true) !== 9
      || (header[3] >> 4) !== (board.flashSize === '16MB' ? 4 : 3) || header[23] !== 1
      || view.getUint32(32, true) !== 0xabcd5432 || field(48) !== build || field(80) !== 'mcrs-esp32s3') return false;
  // V3 and WSL3 have the same chip and flash capacity. Match the model
  // string in the first data segment as well, even for a renamed asset.
  const data = decoder.decode(header.subarray(32, Math.min(32 + view.getUint32(28, true), probeSize)));
  return boards.every(candidate => data.includes(candidate.model) === (candidate === board));
}

export async function verifyUpgrade(data, board, catalog) {
  const asset = catalog?.images?.[board?.id];
  if (!boards.includes(board) || !validCatalog(catalog) || !(data instanceof Uint8Array) || data.byteLength !== asset?.bytes
      || !matchesApp(data, board, catalog.build) || await sha256(data) !== asset.sha256) return false;
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  // Verify the ESP image independently of GitHub's whole-file digest.
  let offset = 24, checksum = 0xef;
  for (let i = 0; i < data[1]; i++) {
    if (offset + 8 > data.length - 32) return false;
    const size = view.getUint32(offset + 4, true);
    offset += 8;
    if (size % 4 || offset + size > data.length - 32) return false;
    const end = offset + size;
    while (offset < end) checksum ^= data[offset++];
  }
  const end = Math.ceil((offset + 1) / 16) * 16;
  return end + 32 === data.length && data[end - 1] === checksum
    && await sha256(data.subarray(0, end)) === hex(data.subarray(end));
}

export async function isReviewed(catalog) {
  if (!validCatalog(catalog)) return false;
  const digest = await sha256(new TextEncoder().encode(JSON.stringify(catalog)));
  return reviewedDigests.includes(digest);
}
