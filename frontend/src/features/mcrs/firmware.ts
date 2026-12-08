export const boards = [
  { id: 'heltec-v4', name: 'Heltec WiFi LoRa 32 V4', flashSize: '16MB' },
  { id: 'heltec-v3', name: 'Heltec WiFi LoRa 32 V3', flashSize: '8MB' },
  { id: 'heltec-wsl3', name: 'Heltec Wireless Stick Lite V3', flashSize: '8MB' },
] as const;
export type Board = typeof boards[number];
export type Firmware = { revision: string; sha256: string; bytes: number };

const path = '/mcrs-firmware/';
const maxImageBytes = 0x220000;

export function readFirmwareCatalog(value: unknown): Partial<Record<Board['id'], Firmware>> {
  if (!value || typeof value !== 'object') throw new Error('Firmware catalog unavailable.');
  const { revision, images } = value as Record<string, unknown>;
  if (typeof revision !== 'string' || !/^[0-9a-f]{40}$/.test(revision) || !images || typeof images !== 'object') {
    throw new Error('Firmware catalog unavailable.');
  }
  const result: Partial<Record<Board['id'], Firmware>> = {};
  for (const board of boards) {
    const image = (images as Record<string, unknown>)[board.id];
    if (!image || typeof image !== 'object') continue;
    const { sha256, bytes } = image as Record<string, unknown>;
    if (typeof sha256 !== 'string' || !/^[0-9a-f]{64}$/.test(sha256)
      || typeof bytes !== 'number' || !Number.isInteger(bytes) || bytes <= 0x20000 || bytes > maxImageBytes) continue;
    result[board.id] = { revision, sha256, bytes };
  }
  return result;
}

export async function loadFirmwareCatalog(signal: AbortSignal) {
  const response = await fetch(path + 'catalog.json', { cache: 'no-store', signal, redirect: 'error' });
  if (!response.ok) throw new Error('Firmware catalog unavailable.');
  return readFirmwareCatalog(await response.json());
}

export async function loadFirmware(board: Board, image: Firmware): Promise<Uint8Array<ArrayBuffer>> {
  const response = await fetch(`${path}${image.revision}/${board.id}.bin`, {
    signal: AbortSignal.timeout(30_000), redirect: 'error',
  });
  if (!response.ok) throw new Error('Firmware download failed. Try again.');
  const data = new Uint8Array(await response.arrayBuffer());
  const integrityError = 'The firmware file failed its integrity check. Reload the page and try again.';
  if (data.byteLength !== image.bytes || data[0] !== 0xe9 || data[0x20000] !== 0xe9) throw new Error(integrityError);
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', data));
  const hash = Array.from(digest, byte => byte.toString(16).padStart(2, '0')).join('');
  if (hash !== image.sha256) throw new Error(integrityError);
  return data;
}
