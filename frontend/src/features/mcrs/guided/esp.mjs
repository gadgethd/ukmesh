// Keep the flashing library, ESP RAM stubs and checksum helper on this origin.
export { ESPLoader, Transport } from 'esptool-js';
import { md5 } from '@noble/hashes/legacy.js';
import { bytesToHex } from '@noble/hashes/utils.js';

export const transferChecksum = bytes => bytesToHex(md5(bytes));
