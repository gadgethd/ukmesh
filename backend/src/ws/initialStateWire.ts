import type { InitialState } from '../contracts/initialStateColumns.generated.js';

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
