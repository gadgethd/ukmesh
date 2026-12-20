/**
 * Unencrypted wire-frame metadata for a MeshCore packet.
 *
 * Only the route header, relay path and fixed-position L1 payload fields are
 * read. Ciphertext is never decrypted. Version 1 (1-byte destination/source
 * hashes, 2-byte MAC) is the only payload format currently defined; unknown
 * payload versions return null field values rather than guessing layout.
 */

export type FrameProtocolFields = {
  payloadType: number;
  payloadVersion: number;
  destinationHash: string | null;
  sourceHash: string | null;
  senderPublicKey: string | null;
  ciphertextBytes: number | null;
};

function byteHex(value: number): string {
  return value.toString(16).padStart(2, '0').toUpperCase();
}

/** Parse raw_hex into protocol fields; null for invalid or truncated frames. */
export function parseFrameProtocol(rawHex: string): FrameProtocolFields | null {
  const hex = String(rawHex ?? '').trim();
  if (!hex || hex.length % 2 !== 0 || !/^[0-9A-Fa-f]+$/.test(hex)) return null;
  const bytes = Buffer.from(hex, 'hex');
  if (bytes.length < 3) return null;

  const header = bytes[0]!;
  const routeType = header & 0x03;
  const payloadType = (header >> 2) & 0x0f;
  const payloadVersion = (header >> 6) & 0x03;
  let offset = 1;
  if (routeType === 0 || routeType === 3) {
    if (bytes.length < offset + 4) return null;
    offset += 4;
  }

  if (bytes.length <= offset) return null;
  const lengthByte = bytes[offset]!;
  offset += 1;
  const hashCount = lengthByte & 0x3f;
  const hashSize = (lengthByte >> 6) + 1;
  if (hashSize > 3) return null;
  const pathBytes = hashCount * hashSize;
  if (bytes.length < offset + pathBytes) return null;
  offset += pathBytes;
  if (bytes.length <= offset) return null;

  const payload = bytes.subarray(offset);
  const fields: FrameProtocolFields = {
    payloadType,
    payloadVersion,
    destinationHash: null,
    sourceHash: null,
    senderPublicKey: null,
    ciphertextBytes: null,
  };
  if (payloadVersion !== 0) return fields;

  // PAYLOAD_VER_1: REQ/RESPONSE/TXT_MSG/PATH carry dest(1)+src(1)+MAC(2)+ciphertext.
  if (payloadType === 0 || payloadType === 1 || payloadType === 2 || payloadType === 8) {
    if (payload.length >= 4) {
      fields.destinationHash = byteHex(payload[0]!);
      fields.sourceHash = byteHex(payload[1]!);
      fields.ciphertextBytes = payload.length - 4;
    }
  } else if (payloadType === 7) {
    // ANON_REQ: dest(1)+sender public key(32)+MAC(2)+ciphertext.
    if (payload.length >= 35) {
      fields.destinationHash = byteHex(payload[0]!);
      fields.senderPublicKey = Buffer.from(payload.subarray(1, 33)).toString('hex').toUpperCase();
      fields.ciphertextBytes = payload.length - 35;
    }
  } else if (payloadType === 4) {
    // ADVERT: public key(32)+timestamp(4)+signature(64)+appdata.
    if (payload.length >= 32) {
      fields.senderPublicKey = Buffer.from(payload.subarray(0, 32)).toString('hex').toUpperCase();
    }
  } else if (payloadType === 5 || payloadType === 6) {
    // GRP_TXT/GRP_DATA: channel hash(1)+MAC(2)+ciphertext.
    if (payload.length >= 3) fields.ciphertextBytes = payload.length - 3;
  }
  return fields;
}
