// Pixel columns for printable ASCII from MCRS, platform/peripherals/ssd1306.
// The display preview uses the same 128 × 64 grid and 6 × 8 character cells.
/*
Copyright 2026 Neil Alexander

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the “Software”), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED “AS IS”, WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
*/

const font = [
  '0000000000', '00005f0000', '0007000700', '147f147f14', '242a7f2a12', '2313086462', '3649552250', '0005030000',
  '001c224100', '0041221c00', '14083e0814', '08083e0808', '0050300000', '0808080808', '0060600000', '2010080402',
  '3e5149453e', '00427f4000', '4261514946', '2141454b31', '1814127f10', '2745454539', '3c4a494930', '0171090503',
  '3649494936', '064949291e', '0036360000', '0056360000', '0814224100', '1414141414', '0041221408', '0201510906',
  '324979413e', '7e1111117e', '7f49494936', '3e41414122', '7f4141221c', '7f49494941', '7f09090901', '3e4149497a',
  '7f0808087f', '00417f4100', '2040413f01', '7f08142241', '7f40404040', '7f020c027f', '7f0408107f', '3e4141413e',
  '7f09090906', '3e4151215e', '7f09192946', '4649494931', '01017f0101', '3f4040403f', '1f2040201f', '3f4038403f',
  '6314081463', '0708700807', '6151494543', '007f414100', '0204081020', '0041417f00', '0402010204', '4040404040',
  '0001020400', '2054545478', '7f48444438', '3844444420', '384444487f', '3854545418', '087e090102', '0c5252523e',
  '7f08040478', '00447d4000', '2040443d00', '7f10284400', '00417f4000', '7c04180478', '7c08040478', '3844444438',
  '7c14141408', '081414187c', '7c08040408', '4854545420', '043f444020', '3c4040207c', '1c2040201c', '3c4030403c',
  '4428102844', '0c5050503c', '4464544c44', '0008364100', '00007f0000', '0041360800', '0804081008',
];

// Construct a path from numbers alone. User text never enters SVG markup.
function row(text, y) {
  let path = '';
  const bytes = new TextEncoder().encode(text);
  for (let i = 0; i < Math.min(bytes.length, 21); i++) {
    const glyph = font[bytes[i] - 32];
    if (!glyph) continue;
    for (let x = 0; x < 5; x++) {
      const bits = parseInt(glyph.slice(2 * x, 2 * x + 2), 16);
      for (let j = 0; j < 7; j++) {
        if (bits & (1 << j)) path += 'M' + (6 * i + x) + ' ' + (8 * y + j) + 'h.91v.91h-.91Z';
      }
    }
  }
  return path;
}

// Mirror MCRS's SSD1306 write_status() and battery.rs. Only the three
// displayed bytes of the public identity ever reach the illustration.
function battery(value) {
  if (value.endsWith('%')) return Number(value.slice(0,-1)) <= 100 ? 'Battery: ' + value : '';
  if (!value.endsWith('mV')) return 'Battery not known';
  const mv = Number(value.slice(0,-2));
  if (mv > 65535) return '';
  const percent = Math.max(0, Math.min(100, Math.floor((mv - 3000) / 12)));
  return 'Battery: ' + (mv / 1000).toFixed(3) + 'V ' + percent + '%';
}

export async function readDisplay(peek, key, name) {
  const prefix = key.slice(0, 6).toLowerCase();
  if (!name) {
    const reply = await peek('get name', line => /^> [^\x00-\x1f\x7f]{1,31}$/.test(line));
    // A new install uses this generated name. A reused board may have
    // reported a different saved name above.
    name = reply?.slice(2) || '';
  }
  const counts = {};
  const last = await peek('status', line => {
    const field = /^(Packets received|Packets sent|Packet errors): (\d{1,10})$/.exec(line);
    if (field && Number(field[2]) <= 0xffffffff) counts[field[1]] = field[2];
    return /^Battery: (?:unknown|\d{1,5}mV|\d{1,3}%)$/.test(line);
  });
  const rx = counts['Packets received'], tx = counts['Packets sent'], errors = counts['Packet errors'];
  return {
    name, prefix,
    packets: rx && tx && errors ? 'RX:' + rx + ' TX:' + tx + ' E:' + errors : '',
    battery: last ? battery(last.slice(9)) : '',
  };
}

export function displayRows({ name, prefix, packets, battery }, version) {
  return [name, 'Prefix: ' + prefix, 'Firmware ' + version.replace('MCRS ', ''), '',
    packets, battery, '', 'Hold PRG for advert'].map(row).join('');
}
