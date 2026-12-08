import { bytesToHex } from '@noble/hashes/utils.js';
import { md5 } from '@noble/hashes/legacy.js';
import { ESPLoader, Transport } from 'esptool-js';
import type { Board } from './firmware.js';

export async function flashMcrs(port: SerialPort, board: Board, data: Uint8Array<ArrayBuffer>, progress: (percent: number) => void) {
  const transport = new Transport(port);
  const loader = new ESPLoader({
    transport,
    baudrate: 460800,
    // The upstream default terminal logs serial details and the device MAC.
    terminal: { clean() {}, write() {}, writeLine() {} },
  });
  try {
    try {
      await loader.main();
    } catch {
      throw new Error('The bootloader did not answer. Hold PRG, tap RST, release PRG, then try again.');
    }
    if (loader.chip.CHIP_NAME !== 'ESP32-S3' || !loader.IS_STUB || loader.secureDownloadMode
      || await loader.detectFlashSize() !== board.flashSize) {
      throw new Error('The connected board does not match this firmware. Check its model and USB port.');
    }
    try {
      await loader.writeFlash({
        fileArray: [{ data, address: 0 }],
        flashSize: 'keep', flashMode: 'keep', flashFreq: 'keep',
        eraseAll: false, compress: true,
        calculateMD5Hash: bytes => bytesToHex(md5(bytes)),
        reportProgress: (_file, written, total) => progress(Math.min(99, Math.round(100 * written / total))),
      });
    } catch {
      throw new Error('The write or readback check failed. Leave the USB cable connected and flash the same image again.');
    }
    progress(100);
    // A USB reset can disconnect the port after the write has been verified.
    await loader.after().catch(() => {});
  } finally {
    await transport.disconnect().catch(() => {});
  }
}
