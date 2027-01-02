import { restart, SetupError } from './safety.mjs';
import { boards, compareVersions, hex, matchesApp, probeSize, sha256, slotSize, tableHash, validCatalog, verifyUpgrade } from '../release.mjs';

// platform/esp32/partitions.csv from MCRS. The table itself must match
// before any other flash reads. We never access NVS, phy_init or meshcore.
const sectorSize = 4096;
const otaData = 0xf000;
const factory = 0x20000;
const slots = [0x220000, 0x420000];

// ESP-IDF ota_select_entry_t. CRC is esp_rom_crc32_le(UINT32_MAX, &seq, 4).
// The two 4 KiB records alternate. Leave the last known good record intact.
function sequenceCrc(seq) {
  let crc = seq;
  for (let bit = 0; bit < 32; bit++) crc = (crc >>> 1) ^ ((crc & 1) ? 0xedb88320 : 0);
  return ~crc >>> 0;
}

const erased = byte => byte === 0xff;
function sequence(record) {
  if (record.every(erased)) return 0;
  const view = new DataView(record.buffer, record.byteOffset, record.byteLength);
  const seq = view.getUint32(0, true), state = view.getUint32(24, true);
  if (!seq || seq === 0xffffffff || view.getUint32(28, true) !== sequenceCrc(seq)
      || ![0xffffffff, 2].includes(state) || !record.subarray(4, 24).every(erased)
      || !record.subarray(32).every(erased)) throw new Error('Unknown OTA state');
  return seq;
}

export function planUpdate(metadata) {
  if (metadata.length !== 2 * sectorSize) throw new Error('Incomplete OTA data');
  const a = sequence(metadata.subarray(0, sectorSize));
  const b = sequence(metadata.subarray(sectorSize));
  const current = Math.max(a, b);
  if ((a && a % 2 !== 1) || b % 2 !== 0 || Math.abs(a - b) > 1 || current >= 0xfffffffe) {
    throw new Error('Unexpected OTA sequence');
  }
  const selected = current ? slots[(current - 1) % 2] : factory;
  const next = current % 2;
  const record = new Uint8Array(sectorSize).fill(0xff);
  const view = new DataView(record.buffer);
  view.setUint32(0, current + 1, true);
  view.setUint32(28, sequenceCrc(current + 1), true);
  return { selected, target: slots[next], selector: otaData + next * sectorSize, record };
}

export function canUpgrade(installed, catalog) {
  return Boolean(boards.includes(installed.board) && validCatalog(catalog)
    && compareVersions(installed.build,'0.3.0')>=0 && compareVersions(installed.build,catalog.version)<0);
}

// esptool-js 0.7.1 returns the raw payload. Consume and verify the final
// SLIP checksum frame before issuing the next command to the ESP stub.
async function read(loader, address, length, checksum) {
  const data = await loader.readFlash(address, length);
  const digest = await loader.transport.read(loader.FLASH_READ_TIMEOUT);
  if (data.length !== length || hex(digest) !== checksum(data)) throw new Error('Bad flash read');
  return data;
}

async function writeImage(port, installed, catalog, data, esp, progress, manual = false, initial = false) {
  const { ESPLoader, Transport, transferChecksum } = esp;
  if (initial ? !(data instanceof Uint8Array && data[0]===0xe9 &&
      await sha256(data.subarray(0x8000,0x9000))===tableHash &&
      matchesApp(data.subarray(factory),installed.board,installed.build)) :
    !canUpgrade(installed,catalog) || !await verifyUpgrade(data,installed.board,catalog)) {
    throw new SetupError('Couldn’t verify this update. Nothing was written. Check for updates again.');
  }
  const protectedBoard = () => new SetupError('This board is protected or doesn’t match the selected firmware. Nothing was written.');
  class UpdateLoader extends ESPLoader {
    async detectChip(...args) {
      await super.detectChip(...args);
      if (this.chip?.CHIP_NAME !== 'ESP32-S3') throw protectedBoard();
      // esptool-js 0.7.1 inherits the original ESP32 revision read at
      // 0x3ff5a00c on S3. Use the S3 ROM's own major/minor readers, as
      // esptool does. Keep this override local to this loader instance.
      this.chip = Object.create(this.chip);
      this.chip.getChipRevision = async loader =>
        100 * await this.chip.getMajorChipVersion(loader) + await this.chip.getMinorChipVersion(loader);
    }

    async runStub() {
      // Read the security flags from the ROM before changing baud or loading
      // the RAM stub. MCRS release images are for unprotected ESP32-S3 boards.
      if (this.chip?.CHIP_NAME !== 'ESP32-S3' || this.secureDownloadMode) throw protectedBoard();
      const info = await this.getSecurityInfo();
      if (info.chipId !== 9 || info.flashCryptCnt !== 0 || info.parsedFlags.SECURE_BOOT_EN !== false
          || info.parsedFlags.SECURE_DOWNLOAD_ENABLE !== false) throw protectedBoard();
      return super.runStub();
    }
  }

  class UpdateTransport extends Transport {
    // In 0.7.1 a failed write leaves the stream locked, so disconnect()
    // can wait forever. Always give the lock back, including on USB loss.
    async write(bytes) {
      const writer = port.writable.getWriter();
      try {
        await writer.write(this.slipWriter(bytes));
      } finally {
        writer.releaseLock();
      }
    }
    trace() {} // USB errors may include device information.
  }
  const transport = new UpdateTransport(port);
  const loader = new UpdateLoader({
    transport, baudrate: 460800, terminal: { clean() {}, write() {}, writeLine() {} },
  });
  // The timeout is per 4 KiB packet, independent of image size.
  loader.FLASH_READ_TIMEOUT = 10_000;
  const readAt = (address, length) => read(loader, address, length, transferChecksum);
  const write = (address, bytes, reportProgress) => loader.writeFlash({
    fileArray: [{ address, data: bytes }], flashMode: 'keep', flashSize: 'keep', flashFreq: 'keep',
    eraseAll: false, compress: true, calculateMD5Hash: transferChecksum, reportProgress,
  });
  let connected = false, writing = false, activating = false;
  try {
    progress('connect');
    await loader.main(manual ? 'no_reset' : 'default_reset');
    connected = true;
    if (loader.chip?.CHIP_NAME !== 'ESP32-S3' || !loader.IS_STUB || loader.secureDownloadMode
        || await loader.detectFlashSize() !== installed.board.flashSize) throw protectedBoard();
    progress('layout');
    const knownLayout=await sha256(await readAt(0x8000,sectorSize))===tableHash;
    if (initial) {
      // Boot ROMs cannot distinguish the two CP210x 8 MB models. If an
      // existing MCRS application identifies the other one, refuse the write.
      if (knownLayout) {
        const plan=planUpdate(await readAt(otaData,2*sectorSize));
        const header=await readAt(plan.selected,probeSize);
        const current=new TextDecoder().decode(header.subarray(48,80)).split('\0')[0];
        if (boards.some(other=>other!==installed.board && matchesApp(header,other,current))) throw protectedBoard();
      }
      writing=true;
      progress('write',0);
      await write(0,data,(_,bytes,total)=>progress('write',Math.min(99,Math.round(100*bytes/total))));
      progress('write',100);
      return;
    }
    if (!knownLayout) {
      throw new SetupError('This repeater uses a different storage layout. Nothing was written.');
    }
    const metadata = await readAt(otaData, 2 * sectorSize);
    const plan = planUpdate(metadata);
    if (!matchesApp(await readAt(plan.selected, probeSize), installed.board, installed.build)
        || plan.selected === plan.target || data.length > slotSize) {
      throw new SetupError('The firmware in flash doesn’t match the repeater we checked. Nothing was written.');
    }

    // Neither the active application nor the original factory image is a
    // write target. writeFlash verifies the entire app before it resolves.
    writing = true;
    progress('write', 0);
    await write(plan.target, data, (_, bytes, total) => progress('write', Math.min(99, Math.round(100 * bytes / total))));
    // Read back the inactive slot itself before touching the selector.
    progress('readback');
    const checked=new Uint8Array(data.length);
    for (let i=0;i<data.length;i+=probeSize) {
      checked.set(await readAt(plan.target+i,Math.min(probeSize,data.length-i)),i);
    }
    if (await sha256(checked)!==catalog.images[installed.board.id].sha256) throw new Error('Readback mismatch');
    progress('write', 100);

    // From here even a lost acknowledgement could mean the new image is
    // already selected. Recovery must only read the running version.
    activating = true;
    progress('activate');
    await write(plan.selector, plan.record);
    const after = await readAt(otaData, 2 * sectorSize);
    if (planUpdate(after).selected !== plan.target) throw new Error('OTA activation mismatch');
  } catch (error) {
    if (error instanceof SetupError) throw error;
    if (activating) throw new SetupError('The update was written. Reconnect to check which version started.', 'verify');
    if (initial && writing) throw new SetupError('USB was interrupted during the flash. Reconnect to identify the running firmware before making any further changes.', 'verify');
    if (writing) throw new SetupError('The update didn’t finish. The previous firmware is still selected. Check again after restart.');
    if (!connected) throw new SetupError('Couldn’t enter flash mode. Hold PRG, tap RST and release PRG. Then reconnect the same board.', 'keys');
    throw new SetupError('Couldn’t confirm the board’s update slot. Nothing was written. Restart it and check again.');
  } finally {
    if (connected) await restart(port);
    await transport.disconnect().catch(() => {});
  }
}


export function installUpgrade(port,installed,catalog,data,esp,progress,manual=false) {
  return writeImage(port,installed,catalog,data,esp,progress,manual);
}

export function flashSetup(port,board,build,data,esp,progress) {
  return writeImage(port,{board,build},null,data,esp,progress,false,true);
}
