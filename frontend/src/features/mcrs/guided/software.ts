import { boundedResponseText } from '../../../utils/api.js';
import { firmwareBytes, loadFirmware, loadFirmwareCatalog, transferSignal, type Board } from '../firmware.js';
import { compareVersions, isReviewed, releaseNumber, type Release } from '../release.mjs';
import { identify, inspect, setupBuild, type Radio } from './radio.js';
import { withConsole } from './console.mjs';
import { SetupError, wait } from './safety.mjs';
import type { Progress } from './ota.mjs';
import pinned from './setup.json';

export type Updates={latest:string|null;catalog:Release|null;stale:boolean;checkedAt:number|null};
export async function readUpdates(signal?:AbortSignal):Promise<Updates> {
  const response=await fetch('/mcrs-updates/catalog.json',{cache:'no-store',redirect:'error',mode:'same-origin',
    signal:transferSignal(15_000,signal)});
  if (!response.ok) throw new SetupError('The update service is unavailable. No changes were made.');
  const info=JSON.parse(await boundedResponseText(response,32_768));
  if (!info || typeof info!=='object' || (info.latest!==null && (typeof info.latest!=='string'||releaseNumber(info.latest)!==info.latest))
    || (info.catalog!==null && !await isReviewed(info.catalog))) {
    throw new SetupError('The release metadata failed verification. No changes were made.');
  }
  const checkedAt=Number.isSafeInteger(info.checkedAt)?info.checkedAt:null;
  return { catalog:info.catalog, latest:info.latest, checkedAt,
    stale:info.stale!==false || !checkedAt || Date.now()-checkedAt>26*3600000 || checkedAt>Date.now()+60_000 };
}

export function updateDecision(radio:Radio,updates:Updates) {
  if (updates.catalog && compareVersions(radio.build,updates.catalog.version)<0) return 'offer';
  if (updates.latest && compareVersions(radio.build,updates.latest)<0) return 'hold';
  return updates.latest && !updates.stale?'current':'unavailable';
}

export async function installSetup(port:SerialPort,board:Board,progress:Progress,signal:AbortSignal) {
  const [{flashSetup},esp]=await Promise.all([import('./ota.mjs'),import('./esp.mjs')]);
  const bytes=await (async()=>{
    try {
      const catalog=await loadFirmwareCatalog(signal);
      const image=catalog[board.id];
      const pin=pinned.images[board.id];
      if (!image || image.revision!==pinned.revision || image.sha256!==pin.sha256 || image.bytes!==pin.bytes) throw new Error();
      return await loadFirmware(board,image,signal);
    } catch { throw new SetupError('The UK Mesh setup image could not be verified. Nothing was written. Check your connection and try again.'); }
  })();
  signal.throwIfAborted();
  await flashSetup(port,board,setupBuild,bytes,esp,progress);
}

export async function updateRadio(port:SerialPort,expected:Radio,catalog:Release,progress:Progress,signal:AbortSignal) {
  const [{installUpgrade},esp]=await Promise.all([import('./ota.mjs'),import('./esp.mjs')]);
  if (!await isReviewed(catalog) || compareVersions(expected.build,catalog.version)>=0) {
    throw new SetupError('No verified upgrade is available for this repeater.');
  }
  let data:Uint8Array;
  try {
    const response=await fetch('/mcrs-updates/'+catalog.commit+'/'+expected.board.id+'-upgrade.bin',
      {cache:'no-store',redirect:'error',mode:'same-origin',signal:transferSignal(30_000,signal)});
    if (!response.ok) throw new Error();
    data=await firmwareBytes(response,catalog.images[expected.board.id].bytes);
  } catch { throw new SetupError('The verified update could not be downloaded. No changes were made.'); }
  signal.throwIfAborted();
  // Bind this user-selected port to the checked key immediately before
  // entering the bootloader. It must not be swapped by another chooser.
  await withConsole(port,command=>identify(command,expected),8000,signal);
  await wait(250);
  signal.throwIfAborted();
  await installUpgrade(port,expected,catalog,data,esp,progress);
}
export async function verifyUpdate(port:SerialPort,expected:Radio,catalog:Release,signal?:AbortSignal) {
  const radio=await inspect(port,expected,signal);
  if (radio.build!==catalog.build) throw new SetupError('The new version has not started. Check the original repeater again. No further writes will be made.','verify');
  return radio;
}
