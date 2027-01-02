// Hand-drawn vector scenery and overlays. Only fixed illustration strings
// and model coordinates go into the SVG. Form values stay out of the markup.
import { views } from './poses.mjs';
import { camera, materials, enclosure, heltec, clipOn } from './model.mjs';

const waves = (x, y, side = 1) => `<g transform="translate(${x} ${y}) scale(${side})" fill="none" stroke="currentColor" stroke-width="2.7" stroke-linecap="round">
  ${[10,18,26].map((r,i) => `<path class="wave wave-${i+1}" d="M${-r*.72} ${-r*.7}a${r} ${r} 0 0 1 ${r*1.44} 0"/>`).join('')}</g>`;

export const symbols = materials;

const shadow = (x,y,w) => `<ellipse cx="${x}" cy="${y}" rx="${w}" ry="17" fill="var(--bg-base)" opacity=".62" filter="url(#uk-hw-glow)"/>`;

// Leave clearance at each end of the projected insertion axis. The same
// geometry works for the fixed SVG camera and the orbiting 3D view.
export function direction([x0,y0], [x1,y1]) {
  const dx = x1-x0, dy = y1-y0;
  const scale = Math.min(1, Math.max(0, (Math.hypot(dx,dy)-14)/49));
  return 'translate(' + (x0+x1)/2 + ' ' + (y0+y1)/2 + ') rotate(' +
    Math.atan2(dy,dx)*180/Math.PI + ') scale(' + scale + ')';
}

function arrows(name, start, end) {
  return `<g class="direction" transform="${direction(start,end)}">
    <g class="${name}-arrow" fill="none" stroke-linecap="round" stroke-linejoin="round">
      ${[0,1,2].map(i => `<g transform="translate(${i*12-12} 0)" opacity="${.4+i*.3}">
        <path d="M-4 -7L3 0 -4 7" stroke="var(--bg-base)" stroke-width="7"/>
        <path d="M-4 -7L3 0 -4 7" stroke="var(--accent)" stroke-width="3.5"/>
      </g>`).join('')}
    </g></g>`;
}

// A moving lead line ends at the projected centre of the control. Both
// controls stay labelled throughout, including with motion switched off.
function marker([x, y], key, label, stick) {
  const sign = key === 'prg' ? -1 : 1;
  const dx = stick ? 0 : -32;
  const dy = sign * 56;
  return `<g class="mark mark-${key}" transform="translate(${x} ${y})">
    <path d="M0 ${19*sign}V${34*sign}L${dx} ${dy}" fill="none" stroke="currentColor" stroke-width="1.7"/>
    <circle r="15" fill="none" stroke="var(--bg-base)" stroke-width="5"/>
    <circle r="15" fill="none" stroke="currentColor" stroke-width="2.8"/>
    <circle class="press" r="13" fill="currentColor"/>
    <circle class="pulse" r="15" stroke="currentColor" stroke-width="2" fill="none"/>
    ${stick ? `<path class="push" d="M-5 ${28*sign}l5 ${-6*sign} 5 ${6*sign}" stroke="currentColor" stroke-width="3" fill="none"/>` : ''}
    <g transform="translate(${dx} ${dy})">
      <rect x="-53" y="-17" width="106" height="34" rx="9" fill="var(--bg-panel)" stroke="currentColor" stroke-width="1.5"/>
      <text class="press-label" font-size="16" y="6" fill="currentColor" text-anchor="middle" font-weight="800">${label}</text>
      ${key === 'prg' ? '<text class="release-label" font-size="16" y="6" fill="currentColor" text-anchor="middle" font-weight="800">Let go</text>' : ''}
    </g></g>`;
}

function portWindow(board) {
  // A non-interactive illustration of Chromium's separate browser dialog.
  const label = !board ? 'USB JTAG/serial or CP210x'
    : board === 'heltec-v4' ? 'USB JTAG/serial debug unit' : 'CP210x USB to UART Bridge';
  return `<g class="port-window" transform="translate(100 139)" font-size="15" font-weight="600">
    <rect y="8" width="340" height="167" rx="16" fill="var(--bg-base)" filter="url(#uk-hw-glow)" opacity=".65"/>
    <rect width="340" height="166" rx="16" fill="var(--bg-panel)" stroke="var(--text-secondary)" stroke-width="1.2"/>
    <text x="20" y="32" fill="var(--text-primary)" font-size="16" font-weight="800">Connect to a serial port</text>
    <rect x="16" y="50" width="308" height="46" fill="var(--bg-base)" stroke="var(--border)" rx="7"/>
    <rect class="chosen" x="16" y="50" width="308" height="46" fill="var(--bg-panel-alt, #243739)" stroke="var(--accent)" rx="7"/>
    <path d="M32 74l5 5 9-11" stroke="var(--accent)" stroke-width="2" fill="none" class="chosen"/>
    <text x="58" y="79" fill="var(--text-primary)">${label}</text>
    <text x="152" y="136" fill="var(--text-secondary)">Cancel</text>
    <rect x="216" y="112" width="108" height="36" fill="var(--accent)" rx="18"/>
    <text x="270" y="136" fill="var(--ukmesh-accent-ink, #071729)" text-anchor="middle" font-weight="800">Connect</text>
    <g class="cursor"><circle r="12" stroke="var(--accent)" stroke-width="2" fill="none" class="click"/>
      <path d="M0 0l2 25 6-6 6 12 6-3-7-12 9-2z" stroke="var(--bg-base)" stroke-width="2" fill="#fff" stroke-linejoin="round"/>
    </g></g>`;
}

// Optional location, Wi-Fi and reporting. This is an illustration only.
function foldedMap() {
  return `<g transform="translate(270,80)" stroke="var(--accent)" stroke-width="2" stroke-linejoin="round">
    <path d="M-108-25 -36-42 36-25 108-42V32L36 49 -36 32 -108 49Z" fill="var(--bg-panel-alt)" />
    <path d="M-36-42V32M36-25V49M-108 10 -66-3 -21 19 14 6 64 13 108 0" opacity=".6" fill="none"/>
    <path d="M0 17C-55-38-5-63 18-39Q36-22 0 17Z" fill="var(--accent)" stroke="var(--bg-base)"/>
    <circle cy="-24" r="8" fill="var(--bg-base)" stroke="none"/>
  </g>`;
}

function network(wifi,iata,offline) {
  const label = /^[A-Z]{3}$/.test(iata) ? iata : 'UK';
  return `<g transform="translate(270 82)" color="var(--accent)" stroke="currentColor" fill="var(--bg-panel-alt)">
    ${wifi ? '<rect x="-70" y="-2" width="140" height="34" rx="8" stroke-width="2"/><path d="M-56 -2v-42 M56-2v-42 M-12 15h24" stroke-linecap="round" stroke-width="4"/>' + waves(0,-16,1.3) :
      '<path d="M-144 -8 -72 25 0 0 63-31 137 8M63-31 78 28 137 8M-144-8 -75-34 0 0" fill="none" stroke-dasharray="4 5" stroke-width="2"/>' +
      [[-144,-8],[-72,25],[63,-31],[137,8],[78,28],[-75,-34]].map(([x,y])=>`<circle cx="${x}" cy="${y}" r="7" stroke-width="2"/>`).join('')+
      '<circle r="30" stroke-width="2"/><text y="6" font-size="19" font-weight="650" text-anchor="middle" stroke="none" fill="var(--text-primary)">'+label+'</text>'}
    ${offline ? '<path d="M-45 -45 45 45" stroke="var(--text-primary)" stroke-width="5"/>' :
      '<path class="flow" stroke-dasharray="5 7" stroke-width="2" d="M0 80V40"/>'}
  </g>`;
}

export function scene(mode, board, iata, offline, lit = false, updating = false) {
  const detected = board;
  if (updating && !board) board = 'heltec-v4';
  const poses = views(mode,board);
  const [pose] = poses;
  const stick = board === 'heltec-wsl3';
  const display = lit ? 'preview' : mode === 'cable' && !updating ? 'factory' : 'off';
  const solid = content => `<g class="physical">${content}</g>`;
  const art = (() => {
    if (mode === 'type' || mode === 'repeater') {
      const badge = mode === 'repeater' ? `<g class="annotation">
        <path d="M152 111v42l60 38" stroke="var(--accent)" stroke-width="1.5" stroke-dasharray="4 4" fill="none"/>
        <circle cx="212" cy="191" r="5" fill="var(--text-primary)" stroke="var(--border)" stroke-width="2"/>
        <rect id="badge" x="26" y="64" width="252" height="47" rx="13" fill="var(--bg-panel)" stroke="var(--accent)" stroke-width="1.4"/>
        <text class="name-tag" x="152" y="94" text-anchor="middle" fill="var(--text-primary)" font-weight="800" font-size="20"></text>
      </g>` : '';
      const [ax,ay] = camera(pose).project(238,-36,0);
      return shadow(258,322,151) + solid(enclosure(pose)) + badge +
        `<g class="aerial-waves three-only annotation" color="var(--accent)" transform="translate(280 59)">
          <g transform="rotate(-90)">${waves(0,0,2)}</g>
          <g transform="rotate(90)">${waves(0,0,2)}</g>
        </g><g class="turn-centre" transform="translate(${ax} ${ay})">
          <g class="turn-arrow" transform="rotate(-11)" stroke-linecap="round" stroke-linejoin="round" fill="none">
            <path d="M27 -14C76 -7 60 16 0 16S-73 -8 -28 -14l-9 -5m9 5-6 9" stroke="var(--bg-base)" stroke-width="6"/>
            <path d="M27 -14C76 -7 60 16 0 16S-73 -8 -28 -14l-9 -5m9 5-6 9" stroke="var(--accent)" stroke-width="3"/>
          </g>
        </g>`;
    }
    if (mode === 'snap') {
      const { project } = camera(pose);
      return solid(clipOn(pose)) + arrows('clip', project(313,78,61),project(313,78,6)) + `<g class="annotation">
        <path stroke="var(--guided-warn)" stroke-width="2" fill="none" d="M320 230l31 40h62"/>
        <rect x="355" y="251" width="134" height="38" rx="9" fill="var(--bg-panel)" stroke="var(--guided-warn)"/>
        <text x="422" y="276" font-weight="800" font-size="17" text-anchor="middle" fill="var(--guided-warn)">LoRa socket</text>
      </g>`;
    }
    if (mode === 'models') {
      return solid(poses.map(p=>heltec(p.id, p, {plugged:false}).art).join(''));
    }
    if (mode === 'picker') {
      return solid(heltec(board, pose, {display}).art) + portWindow(detected);
    }
    if (['wifi','location','mqtt'].includes(mode)) {
      const above = mode === 'location' ? foldedMap() : network(mode === 'wifi', iata, offline);
      return shadow(285,320,128) + above + solid(heltec(board, pose, {display}).art);
    }
    const cable = mode === 'cable';
    const finished = mode === 'done';
    const model = heltec(board, pose, {display});
    let overlay = '';
    if (mode === 'keys') overlay += marker(model.prg, 'prg', stick ? 'Hold USER' : 'Hold PRG', stick);
    if (finished && !stick) overlay += marker(model.prg, 'prg', 'Tap PRG', false);
    if (mode === 'keys' || mode === 'reset') overlay += marker(model.rst, 'rst', 'Tap RST', stick);
    if (cable) {
      const { project } = camera(pose);
      const middle = stick ? 72 : 78;
      const [x,y] = project(-6, middle, 8.5);
      overlay = arrows('plug', project(-85, middle, 8.5),[x,y]) + `
        <g class="socket-anchor" transform="translate(${x} ${y})">
          <circle r="29" stroke="var(--accent)" stroke-width="2.5" fill="none" class="socket-halo"/>
        </g>`;
    }
    if (finished || mode === 'ready') {
      overlay += '<g class="completion-mark" transform="translate(464 69)"><circle r="23" fill="var(--bg-panel-alt, #243739)" stroke="var(--online)" stroke-width="2"/><path d="M-12 0l8 8 16-17" fill="none" stroke="var(--online)" stroke-width="4" stroke-linecap="round" stroke-linejoin="round"/></g>';
    }
    return shadow(pose.x,302,159) + solid(model.art) + overlay;
  })();
  return '<g class="illustration">' + art + '</g>';
}
