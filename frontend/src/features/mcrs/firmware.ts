import { boundedResponseText } from '../../utils/api.js';
import { boards } from './release.mjs';
export { boards };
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

export function transferSignal(timeout: number, signal?: AbortSignal) {
  const deadline = AbortSignal.timeout(timeout);
  return signal ? AbortSignal.any([deadline, signal]) : deadline;
}

// The received body can be compressed or chunked. Bound the actual decoded
// bytes, and reject partial downloads before opening a bootloader.
export async function firmwareBytes(response: Response, expected: number) {
  const invalid = new Error('The firmware file failed its size check. Reload the page and try again.');
  if (!response.ok || !response.body || !Number.isSafeInteger(expected) || expected <= 0 || expected > maxImageBytes
      || Number(response.headers.get('content-length')) > maxImageBytes) {
    void response.body?.cancel().catch(() => {});
    throw invalid;
  }
  const reader = response.body.getReader();
  const image = new Uint8Array(expected);
  let offset = 0;
  try {
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) break;
      if (chunk.value.length > expected - offset) {
        void reader.cancel().catch(() => {});
        throw invalid;
      }
      image.set(chunk.value, offset);
      offset += chunk.value.length;
    }
  } finally { reader.releaseLock(); }
  if (offset !== expected) throw invalid;
  return image;
}

export async function loadFirmwareCatalog(signal: AbortSignal) {
  const response = await fetch(path + 'catalog.json', { cache: 'no-store', signal: transferSignal(15_000, signal),
    mode: 'same-origin', redirect: 'error' });
  if (!response.ok) throw new Error('Firmware catalog unavailable.');
  return readFirmwareCatalog(JSON.parse(await boundedResponseText(response, 32_768)));
}

export async function loadFirmware(board: Board, image: Firmware, signal?: AbortSignal): Promise<Uint8Array<ArrayBuffer>> {
  const response = await fetch(`${path}${image.revision}/${board.id}.bin`, {
    signal: transferSignal(30_000, signal), mode: 'same-origin', redirect: 'error',
  });
  if (!response.ok) throw new Error('Firmware download failed. Try again.');
  const integrityError = 'The firmware file failed its integrity check. Reload the page and try again.';
  const data = await firmwareBytes(response, image.bytes).catch(() => {
    signal?.throwIfAborted();
    throw new Error(integrityError);
  });
  if (data.byteLength !== image.bytes || data[0] !== 0xe9 || data[0x20000] !== 0xe9) throw new Error(integrityError);
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', data));
  const hash = Array.from(digest, byte => byte.toString(16).padStart(2, '0')).join('');
  if (hash !== image.sha256) throw new Error(integrityError);
  return data;
}
