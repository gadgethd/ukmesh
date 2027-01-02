import { boards } from '../../firmware.js';

// Fixed, repeatable starting views for both the interactive and SVG guides.
export function views(mode, board) {
  const stick = board === 'heltec-wsl3';
  const keys = mode === 'keys' || mode === 'reset';
  const cable = mode === 'cable';
  const view = (id, pose) => ({
    id, pitch:26, turn:14, spin:-9, cx:id === 'heltec-wsl3' ? 190 : 162, cy:id === 'heltec-wsl3' ? 72 : 78, ...pose,
  });
  if (mode === 'models') {
    // Each model occupies its own third of the 540 × 352 drawing. The
    // matching native buttons use that same frame in both renderers.
    return boards.map(({id},i) =>
      view(id, {x:154, y:(i+.5)*352/3, zoom:id==='heltec-wsl3' ? .65 : .72, spin:-12, pitch:44, turn:14}));
  }
  if (mode === 'type' || mode === 'repeater') {
    return [view('case', { x:245, y:246, zoom:1.02, cx:155, cy:86, turn:16, spin:-16, pitch:37 })];
  }
  if (mode === 'snap') {
    return [view('heltec-v4', { x:288,y:214,cx:313,cy:78,zoom:2.85,turn:16,spin:-18,pitch:48 })];
  }
  if (mode === 'picker') return [view(board, {x:282,y:78,zoom:stick ? .62 : .69,pitch:28,spin:-10})];
  if (['wifi','location','mqtt'].includes(mode)) return [view(board, {x:277,y:245,zoom:stick ? .82 : 1,pitch:30,spin:-11})];
  // The cable and buttons share one angle so the socket stays on the
  // same axis as the plug and the controls are easy to follow.
  if (cable || keys) return [view(board, {x:cable ? 360 : 294, y:176,
    zoom:stick ? (cable ? .84 : 1.02) : (cable ? .96 : 1.23), spin:-8, pitch:16, turn:9})];
  return [view(board, { x:286, y:176, zoom:stick ? 1.02 : 1.32, spin:-7, pitch:14, turn:10 })];
}
