// Original orthographic models for the USB guide. Positive X runs from
// USB to the antenna. Positive Y runs from the program button to reset.
// The top, socket, switch caps, glass and cable each have their own height.
// Project at SVG resolution so the guide works without a GPU or WebGL.
const repeat = (n, draw) => Array.from({ length: n }, (_, i) => draw(i)).join('');
const paint = name => name.startsWith('#') || name === 'none' ? name : 'url(#uk-hw-' + name + ')';
const rect = (x, y, w, h, r, fill, stroke = 'none', width = 1) =>
  `<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="${r}" fill="${paint(fill)}" stroke="${paint(stroke)}" stroke-width="${width}"/>`;
const dot = (x, y, r, fill, stroke = 'none', width = 1) =>
  `<circle cx="${x}" cy="${y}" r="${r}" fill="${paint(fill)}" stroke="${paint(stroke)}" stroke-width="${width}"/>`;
const line = (d, color, width = 1) =>
  `<path d="${d}" fill="none" stroke="${paint(color)}" stroke-linecap="round" stroke-linejoin="round" stroke-width="${width}"/>`;
const group = (transform, children, cls = '') => `<g transform="${transform}" class="${cls}">${children}</g>`;
const at = (x, y, children, cls) => group(`translate(${x} ${y})`, children, cls);
const ink = (x, y, text, size = 8, color = '#edf5ff') =>
  `<text x="${x}" y="${y}" fill="${color}" font-family="var(--font-body, sans-serif)" font-size="${size}" font-weight="800" text-anchor="middle">${text}</text>`;
const gradient = (id, colors, axis = 'diagonal') => {
  const xy = { x: '100%" y2="0%', y: '0%" y2="100%', diagonal: '100%" y2="100%' };
  return `<linearGradient id="uk-hw-${id}" x2="${xy[axis]}">` +
    colors.map((c,i) => `<stop offset="${i / (colors.length - 1)}" stop-color="${c}"/>`).join('') + '</linearGradient>';
};

export const materials = [
  gradient('pcb', ['#384559', '#172437', '#1c2b40', '#131d2a']),
  gradient('ivory', ['#f3f7ff', '#a6b9ce', '#fff', '#95a7be']),
  gradient('gold', ['#ffce70', '#fff0b0', '#df9e39', '#ffc15a', '#b97227']),
  gradient('brass', ['#9d6327', '#ffc866', '#fff6bd', '#ffd361', '#c98624', '#905921'], 'x'),
  gradient('steel', ['#8195ae', '#e1f2ff', '#9aafc6', '#d0dfee', '#64788d']),
  gradient('chrome', ['#566a82', '#e0f3ff', '#97a8bb', '#cddfee', '#47586c'], 'y'),
  gradient('switch', ['#607893', '#1d293a', '#0b121e']),
  gradient('rim', ['#8caecc', '#283551', '#445f80', '#1a263a']),
  gradient('glass', ['#22364b', '#0a1420', '#050b12', '#101f31']),
  gradient('cable', ['#0b121f', '#405776', '#22314b', '#0c1627'], 'y'),
  gradient('plug', ['#25545c', 'var(--accent)', '#368690', '#225566', '#193747'], 'y'),
  gradient('lid', ['#3d6066', '#2b434a', '#18363c', '#102128']),
  gradient('edge', ['var(--accent)', '#48959c', '#28606b', '#17323b']),
  gradient('whip', ['#102037', '#3d5573', '#1f3149', '#101a2c', '#080f1c'], 'x'),
  gradient('label', ['#ecf7ff', '#99b3d0']),
  gradient('panel', ['#29405c', '#121d30', '#1a2b43']),
  '<filter id="uk-hw-glow" x="-100%" width="300%" y="-100%" height="300%"><feGaussianBlur stdDeviation="4"/></filter>',
].join('');

export function camera({ x, y, cx, cy, zoom = 1, pitch = 26, turn = 14, spin = -9 }) {
  const rad = Math.PI / 180;
  const c = Math.cos(spin * rad), s = Math.sin(spin * rad);
  const cp = Math.cos(pitch * rad), sp = Math.sin(pitch * rad);
  const ct = Math.cos(turn * rad), st = Math.sin(turn * rad);
  const project = (u, v, w) => {
    const a = ct * (u - cx) + st * w;
    const b = cp * (v - cy) - sp * (ct * w - st * (u - cx));
    return [x + zoom * (c * a - s * b), y + zoom * (s * a + c * b)];
  };
  // Planar faces use the projected unit vectors as SVG bases. Rounded
  // extrusions use identical cross-sections and an offset in model Z.
  const face = (z, shapes) => {
    const [ex, ey] = project(0, 0, z);
    const [ax, ay] = project(1, 0, z), [bx, by] = project(0, 1, z);
    const matrix = [ax-ex, ay-ey, bx-ex, by-ey, ex, ey].map(v => v.toFixed(4));
    return group('matrix(' + matrix.join(' ') + ')', shapes);
  };
  function body(z, depth, shape, top) {
    const slices = Math.max(1, Math.ceil(depth * .65));
    return repeat(slices, i => face(z + depth * i / slices, shape)) + face(z + depth, top);
  }
  return { project, face, body };
}

const bolt = (x, y, size = 1) => group(`translate(${x} ${y}) scale(${size})`,
  dot(0, 0, 9, '#0c1421', '#6a7e9d', .7) + dot(0, 0, 7, 'steel', '#d4edff', .8) +
  line('M-3 0h6 M0 -3v6', '#3f5269', 1.9));
const socket = (x, y) => at(x, y, rect(-10, -10, 20, 20, 2, 'steel') +
  dot(0, 0, 9, '#55381e') + dot(0, 0, 8, 'gold') +
  dot(0, 0, 5.5, '#6d451e') + dot(0, 0, 4, '#fff2c0') + dot(0, 0, 2, '#cc872a'));
const light = (x, y) => at(x, y, rect(-6, -4, 12, 8, 1.4, 'steel') + rect(-4,-4,8,8,1,'#ffdf77') +
  '<g class="lamp">' + dot(0, 0, 9, '#58ddff') + dot(0, 0, 4.2, '#cbfcff') + '</g>');
const capacitor = (x, y, fill = '#6b4629') =>
  at(x, y, rect(0, 0, 13, 7, 1.2, 'chrome') + rect(2.7, -.3, 7.6, 7.6, 1.2, fill, '#0b1224', .65));
const chip = (x, y) => at(x, y,
  repeat(4, i => rect(-5, i * 5.5, 26, 3.4, .6, 'chrome')) +
  rect(-1, -2, 18, 23, 1, 'switch', '#556279', .5) + dot(3, 2, 1, '#a6b5c7'));
function pads(count, spacing, start, h, fill) {
  return [6.5, h - 6.5].map(y => repeat(count, i => {
    const x = start + i * spacing;
    return (i === 0 ? rect(x-4.9, y-5, 9.8, 10, .6, fill) : dot(x, y, 4.7, fill))
      + dot(x, y, 2.75, '#050b16', '#7e654a', .6);
  })).join('');
}

function oled(x, y, width, mode) {
  const contents = mode === 'preview'
    ? '<path class="oled-name" fill="var(--accent)"/>'
    : mode === 'factory' ? '<g class="factory">' + ink(64, 31, 'HELTEC', 15, '#a2ddff') +
      ink(64, 42, 'A U T O M A T I O N', 6, '#a2ddff') + '</g>' : '';
  return at(x, y, rect(-3,-3,width+6,width/2+6,3,'#010710','#485973',.7) +
    group(`scale(${width / 128})`, contents, 'pixels'));
}

function screen(cam, v4, mode) {
  const { body, face } = cam;
  const base = rect(91, 17, 210, 122, 8, v4 ? '#0b1423' : '#647a90', '#17283e');
  const lid = rect(91,17,210,122,8,v4 ? 'panel' : 'ivory',v4 ? '#7390b4' : '#f1fbff',1.2);
  const trim = v4 ? [103, 289].map(x => bolt(x, 29) + bolt(x, 127)).join('')
    : rect(125, 130, 143, 10, 2, '#101d32') + rect(274, 17, 25, 17, 3, '#1da897') +
      [101, 290].map(x => dot(x, 127, 6, '#71889b', '#efffff')).join('');
  return body(3, 15, base, lid + trim + rect(113, 23, 166, 106, 6, 'glass', '#040914', 1.7)) +
    face(19, oled(122, 38, 148, mode) +
    '<path fill="#a6ceff" opacity=".055" d="M116 25H217L157 127H116Z"/>');
}

function switchCap(cam, key, x, y, v4, stick) {
  const { face, body } = cam;
  const housing = rect(-13, -8, 26, 16, 2, '#455474', '#1b2a40');
  const rim = rect(-13, -8, 26, 16, 2, 'chrome', '#d1dce8');
  let base, cap;
  if (stick) {
    const side = key === 'prg' ? -1 : 1;
    base = body(0, 8, at(x,y,housing), at(x,y,rim));
    cap = face(7, at(x, y + 10 * side, rect(-6,-4,12,8,1.5,'switch','#657b91')));
  } else {
    base = body(1, 6, at(x, y, housing), at(x,y,rim + dot(0,0,7,'#273852')));
    cap = body(7, 4, at(x,y,dot(0,0,6.1, v4 ? '#8fa7c1' : '#0c1421')),
      at(x, y, dot(0,0,6.1,v4 ? 'ivory' : 'switch',v4 ? '#e6f5ff' : '#56667a',.8)));
  }
  return base + `<g class="cap cap-${key}">${cap}</g>`;
}

function usb(cam, y, plugged) {
  const { face, body } = cam;
  const shell = rect(-7,y-28,51,56,3,'#586c83','#394c69',1.3);
  const top = rect(-7,y-28,51,56,3,'chrome','#d5e9ff',.9) +
    [-12,12].map(d => rect(21,y+d-5,7,10,1,'#3b4757') + rect(38,y+d-6,7,12,1,'#101927')).join('') +
    line(`M-4 ${y-26}v52`,'#ebfaff',1.5);
  const jack = body(1, 15, shell, top);
  if (!plugged) return jack;
  // The metal tongue slides underneath the port while the strain relief
  // and grip remain outside. Insertion is along the board's actual X axis.
  const lead = rect(-360,-13,251,26,11,'cable','#45648d') +
    rect(-132,-17,50,34,7,'plug','#4275ae') +
    repeat(4,i=>rect(-126 + i*8,-15,3,30,1,'#123c76')) +
    rect(-95,-25,87,50,9,'plug','#81c9ff') +
    rect(-8,-18,33,36,3,'chrome','#ccddf1') +
    line('M-66 0h29m-19 0 7-7h6m-10 7 6 7h7','#d2ecff',2.1) +
    dot(-66,0,3.5,'#d2ecff') + dot(-43,-7,2.7,'#d2ecff') +
    rect(-42,4,5.5,5.5,.5,'#d2ecff') + '<path d="M-37 -4v8l6-4z" fill="#d2ecff"/>';
  return face(8, at(0,y,'<g class="plug">'+ lead + '</g>')) + jack;
}

function loraBoard(cam, v4, mode) {
  const { body, face } = cam;
  const outline = 'M15 0H301V21L324 44V112L301 135V156H15L0 141V15Z';
  const pcb = (fill, stroke) => `<path d="${outline}" fill="${paint(fill)}" stroke="${stroke}" stroke-width="1.1"/>`;
  const silk = v4 ? '#d5e4f5' : '#152438';
  const tracks = repeat(5, i => line(`M${38+i*4} 29v${21-i*3}l22 20v15l-7 7v20`,
    v4 ? '#42516b' : '#889fb5', 1));
  const parts = pads(18,15.9,21,156,v4 ? 'gold' : 'steel') +
    socket(313,78) + light(62,133) + ink(24,44,'PRG',8,silk) + ink(24,118,'RST',8,silk) +
    chip(57,42) + chip(58,97) + capacitor(74,22) + capacitor(46,20,'#273547') +
    capacitor(74,33,'#223447') + capacitor(72,121) + capacitor(71,133) +
    repeat(5,i=>group(`translate(${54 + i * 7} 70) rotate(90)`, capacitor(0,0,'#1c2635'))) +
    group('translate(77 63) rotate(-90)', rect(-3,-8,22,13,1,silk) +
      ink(8,2,v4 ? 'V4' : 'V3',10,v4 ? '#192a42' : '#f7fbff')) +
    (v4 ? [41,54,102,115].map(n=>dot(309,n,3.7,'gold') + dot(309,n,2,'#0b1520')).join('')
      : socket(73, 29));
  return body(-9,9,pcb('#1a273a','#0e1828'),pcb(v4 ? 'pcb' : 'ivory',v4 ? '#69839f' : '#edf6ff')) +
    face(1, tracks + parts) + screen(cam, v4, mode);
}

function stickBoard(cam) {
  const { body, face } = cam;
  const parts = pads(20,15.4,45,144,'steel') +
    ink(21,26,'USER',9) + ink(21,124,'RST',9) + chip(54,26) + chip(53,92) +
    capacitor(54,58) + capacitor(54,72, '#1d2d43') + light(52,120) + socket(89,113) + socket(308,32) +
    repeat(4,i=>capacitor(75, 19+i*10, '#1c2b3e')) +
    rect(330,20,42,104,4,'#0c1321','#8fa4b9') +
    line('M339 29h24v48h-12V46 M339 30v85h25V90','gold',9);
  const shield = 'M78 52H99V22H294V46H320V122H104V101H78Z';
  return body(-9,9,rect(0,0,380,144,12,'#1a263d'),rect(0,0,380,144,12,'pcb','#8a9fb9')) +
    face(1, parts) + body(1, 10, `<path d="${shield}" fill="#6e8299"/>`,
      `<path d="${shield}" fill="url(#uk-hw-steel)" stroke="#cfdef1"/>` +
      ink(144,45,'HELTEC',13,'#23384f') + ink(194,77,'ESP32S3 + SX1262',15,'#0f1b2e') +
      ink(157,100,'LoRa + WiFi + BLE',9,'#213044') +
      rect(250, 91, 33, 16,3,'#1d2e46') + ink(266,103,'V3',11) +
      repeat(4,i=>line(`M${239 + 4*i} 24l-68 94`,'#c6d6e6',1)));
}

// Anchors are projected from the tops of the physical controls. The Stick's
// USER and RST move inwards from the board edge, unlike the two face buttons.
export function heltec(id, pose, { plugged = true, display = 'off' } = {}) {
  const stick = id === 'heltec-wsl3', v4 = id === 'heltec-v4';
  const width = stick ? 380 : 324, height = stick ? 144 : 156;
  const cam = camera({ cx: width/2, cy: height/2, ...pose });
  const y = stick ? 5 : 27, x = stick ? 21 : 23;
  const art = (stick ? stickBoard(cam) : loraBoard(cam, v4, display)) +
    usb(cam, height/2, plugged) +
    switchCap(cam, 'prg', x,y,v4,stick) + switchCap(cam,'rst',x,height-y,v4,stick);
  const pad = stick ? -5 : y;
  return {
    art: `<g class="board ${stick ? 'side-buttons' : 'face-buttons'}">${art}</g>`,
    prg: cam.project(x, pad, 10), rst: cam.project(x, height - pad, 10),
    jack: cam.project(-8,height/2,10), screen: cam.project(196,78,19),
  };
}

function aerial() {
  const base = rect(-23,-9,46,17,4,'whip','#557ba4') +
    rect(-19,-17,38,9,2,'brass') + rect(-14,-48,28,34,2,'brass') +
    repeat(7,i=>line(`M-14 ${-19-4*i}l28 -3`, '#84491c',1.5));
  const grip = rect(-16,-60,32,36,6,'whip','#4a6d95') +
    rect(-21,-41,42,31,5,'whip','#597292') +
    repeat(5,i=>rect(-19,-36+4.6*i,38,1.5,.7,'#0b1427')) +
    rect(-16,-55,32,5,1,'#69baff') +
    '<g class="collar">' + rect(-8,-40,3,28,1.2,'#84c4ff') + '</g>';
  const whip = '<path d="M-15 -56L-10 -143Q-9 -156 0 -156Q9 -156 10 -143L15 -56Z" fill="url(#uk-hw-whip)" stroke="#4d6588"/>' +
    line('M-8 -65l4 -77','#527196',1.6);
  const waves = at(0,-142, [1,2,3].map(i => group('scale(' + i + ')',
    line('M-22 -12a25 25 0 0 0 0 24 M22 -12a25 25 0 0 1 0 24', '#67bdff', 2.4/i),
    'wave wave-' + i)).join(''), 'aerial-waves');
  return base + '<g class="aerial">' + whip + grip + '</g>' + waves;
}

export function enclosure(pose) {
  const { body, face } = camera({ cx: 155, cy: 86, ...pose });
  const side = rect(0,0,310,172,24,'panel','#142133');
  const top = rect(0,0,310,172,24,'lid','#70a2dc',1.3) +
    rect(10,10,290,152,17,'none','#142c49',1.3) + rect(11,11,288,150,16,'none','#4974a6',.7);
  const box = body(-24, 18,side,side) + body(-6,4, rect(0,0,310,172,24,'edge'),side) +
    body(-2,20,rect(0,0,310,172,24,'panel','#1d3959'),top);
  const hardware = [23,287].map(x => bolt(x,24,.83)+bolt(x,148,.83)).join('') +
    rect(33,18,244,136,14,'#061023','#547d9f',1.2) + rect(36,21,238,130,11,'glass','#050d15',2) +
    repeat(5, i=> rect(282,65+i*10,11,4,2,'#09182b','#36557c',.6)) +
    dot(22,82,6,'#0a1b33','#50729f') + dot(22,82,3.5,'#273d54') +
    ink(155,166,'868 MHz',9,'#aac9ef');
  return face(0,at(238,0,aerial())) + box + face(19,hardware +
    oled(43,30,224,'off') + '<path d="M41 24H159L88 148H40Z M169 24h20l-71 124H98Z" fill="#94d6ff" opacity=".065"/>');
}


export function clipOn(pose) {
  const cam = camera(pose);
  const lead = line('M339 78c35 0 53-26 117-19', '#0d1726', 11) +
    line('M339 77c35 0 53-26 117-19', '#475974', 3) +
    rect(313,71,24,14,2,'gold') + rect(331,71,9,14,1,'chrome') +
    dot(313,78,10,'brass','#ffdf8a') + dot(313,78,7,'steel','#ba7c23');
  return loraBoard(cam,true,'off') + '<g class="clip-lead">' + cam.face(12, lead) + '</g>';
}
