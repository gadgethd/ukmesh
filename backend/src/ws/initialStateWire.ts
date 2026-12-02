import { setImmediate as checkpoint } from 'node:timers/promises';
import { INITIAL_STATE_COLUMNS_FORMAT, initialStateColumnKeys, type InitialState } from '../contracts/initialStateColumns.generated.js';

/** The live link stream supplements the ranked initial link seed. Keep all
 * required state and as many of the most recent links as fit the wire budget. */
export function serializeLegacyInitialState(state: InitialState, cursor: string | undefined, limit: number): string | null {
  const header = JSON.stringify({type: state.type, ts: state.ts, cursor}).slice(0, -1) + ',"data":{';
  const pieces = [header];
  let size = Buffer.byteLength(header) + 2; // closing data and message braces
  for (const key of ['nodes', 'packets', 'messages', 'viable_links'] as const) {
    const prefix = (key === 'nodes' ? '' : ',') + JSON.stringify(key) + ':[';
    size += prefix.length + 1;
    if (size > limit) return null;
    pieces.push(prefix);
    let first = true;
    for (const row of state.data[key]) {
      const text = JSON.stringify(row);
      const bytes = Buffer.byteLength(text) + (first ? 0 : 1);
      if (size + bytes > limit) {
        if (key === 'viable_links') break;
        return null;
      }
      if (!first) pieces.push(',');
      pieces.push(text);
      first = false;
      size += bytes;
    }
    pieces.push(']');
  }
  pieces.push('}}');
  return pieces.join('');
}

const collections = ['nodes', 'packets', 'messages', 'viable_links'] as const;

/** Account for framing, shape declarations and rows before accepting each row.
 * Only the optional ranked link seed can be shortened. Yield while encoding
 * large snapshots so established readers can keep draining the journal. */
export async function serializeColumnInitialState(
  state: InitialState, cursor: string | undefined, limit: number, signal: AbortSignal,
): Promise<string | null> {
  signal.throwIfAborted();
  const header = JSON.stringify({type: state.type, format: INITIAL_STATE_COLUMNS_FORMAT, ts: state.ts, cursor})
    .slice(0, -1) + ',"data":{';
  const parts = [header];
  const emptyCollections = collections.map(key => JSON.stringify(key) + ':{"shapes":[],"rows":[]}');
  let bytes = Buffer.byteLength(header) + emptyCollections.join(',').length + 2;
  if (bytes > limit) return null;

  let sliceStart = performance.now();
  for (const key of collections) {
    const shapeIndices = new Map<string, number>();
    const shapes: string[] = [];
    // Row chunks can go straight into the final join. The shape table comes
    // after the rows on this JSON object and can be completed as we go.
    if (key !== 'nodes') parts.push(',');
    parts.push(JSON.stringify(key), ':{"rows":[');
    let firstRow = true;
    const chunk: string[] = [];
    let previousFields: string[] | undefined;
    let previousIndex = 0;
    for (const row of state.data[key]) {
      const fields = initialStateColumnKeys(row);
      const sameShape = previousFields?.length === fields.length &&
        fields.every((field, i) => field === previousFields![i]);
      const shape = sameShape ? '' : JSON.stringify(fields);
      const knownIndex = sameShape ? previousIndex : shapeIndices.get(shape);
      const values = JSON.stringify([knownIndex ?? shapes.length, ...fields.map(field => row[field])]);
      const shapeBytes = knownIndex === undefined ? Buffer.byteLength(shape) + Number(shapes.length > 0) : 0;
      const extra = shapeBytes + Buffer.byteLength(values) + Number(!firstRow);
      if (bytes + extra > limit) {
        if (key === 'viable_links') break;
        return null;
      }
      if (knownIndex === undefined) {
        shapeIndices.set(shape, shapes.length);
        shapes.push(shape);
      }
      previousFields = fields;
      previousIndex = knownIndex ?? shapes.length - 1;
      if (!firstRow) chunk.push(',');
      chunk.push(values);
      if (chunk.length >= 256) {
        parts.push(chunk.join(''));
        chunk.length = 0;
      }
      firstRow = false;
      bytes += extra;
      if (performance.now() - sliceStart >= 4) {
        await checkpoint(undefined, {signal});
        sliceStart = performance.now();
      }
    }
    parts.push(chunk.join(''), '],"shapes":[', shapes.join(','), ']}');
  }
  parts.push('}}');
  return parts.join('');
}
