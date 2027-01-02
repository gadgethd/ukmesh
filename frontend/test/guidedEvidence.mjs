// Render an offline evidence index from the explicitly named, masked fixture
// captures. Never include traces, request logs, downloads or other files.
import { readFile, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { launch } from './guidedFixture.mjs';

if(!process.env.GUIDED_EVIDENCE) throw new Error('Specify the directory of masked browser captures in GUIDED_EVIDENCE.');
const directory=resolve(process.env.GUIDED_EVIDENCE);
const pairs=[
  ['390','390 × 844','Standard'],['390-contrast','390 × 844','Higher contrast'],
  ['1440','1440 × 900','Standard'],['1440-contrast','1440 × 900','Higher contrast'],
  ['3840-standard','3840 × 2160','Standard'],['3840','3840 × 2160','Higher contrast'],
];
const frames=[
  ['account','Reporting and account choice'],['review-profile','Review with secrets masked'],
  ['one-time','Save the fixed password'],['waiting','Connected and waiting for RX'],
  ['owner-registered','Registered'],['owner-probation','Private verification'],
  ['owner-extended','Extended verification'],['owner-review','Operator review pending'],
  ['owner-trusted','Verified'],['operator','Local operator evidence'],
  ['stick-buttons','Wireless Stick Lite controls'],['fallback','Static guidance'],
  ['update-hold','Upgrade held for qualification'],['wizard-320','320 px with static guidance'],
  ['boards-320','320 px model selection'],['wizard-1280','1280 px laptop'],
  ['boards-1280','Laptop model selection'],
];
const images = new Set(frames.map(([name])=>name));
for (const [id] of pairs) for(const page of ['login','wizard','boards','pending']) images.add(page+'-'+id);
const sizes={};
for(const name of images) {
  const bytes=await readFile(join(directory,name+'.png'));
  if (bytes.toString('hex',0,8)!=='89504e470d0a1a0a') throw new Error('Expected PNG capture '+name);
  sizes[name]=[bytes.readUInt32BE(16),bytes.readUInt32BE(20)];
}
function figure(name,title) {
  const [width,height]=sizes[name];
  return `<figure><figcaption>${title}<small>${width} × ${height}</small></figcaption>
    <a href="${name}.png"><img width="${width}" height="${height}" src="${name}.png" alt="${title}"></a></figure>`;
}
const html=`<!doctype html><html lang="en-GB"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; img-src 'self' file:; style-src 'unsafe-inline'">
<title>UK Mesh DEV · Guided repeater setup</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#0b1218;color:#f6fbfd;font:16px/1.5 system-ui,sans-serif}
main{max-width:1760px;margin:auto;padding:clamp(12px,2vw,32px)}
h1{font-size:clamp(26px,3vw,42px);line-height:1.17;letter-spacing:-.03em;margin:.3em 0}
p{max-width:78ch;color:#c7d4dc}nav{display:flex;flex-wrap:wrap;gap:12px 22px}
a{color:#85e7f4;text-underline-offset:.22em}a:focus-visible{outline:3px solid #85e7f4;outline-offset:4px}
section{border-top:1px solid #35444b;margin-top:36px;padding:18px 0}h2{font-size:22px;margin:0}
h2 span,small{color:#a9bdc9;font:14px/1.45 ui-monospace,monospace}
h2,figcaption{display:flex;justify-content:space-between;gap:.6em;align-items:baseline;flex-wrap:wrap}
div{display:grid;gap:16px;grid-template-columns:repeat(2,minmax(0,1fr));align-items:start}
figure{min-width:0;margin:15px 0 0}figcaption{font-weight:600;margin-bottom:8px}
img{display:block;width:100%;height:auto;object-fit:contain}figure a{display:block;border:1px solid #3b4c57}
.pair{padding:18px;background:#101a22}.phone{max-width:840px;margin-inline:auto}
@media(max-width:680px){div{grid-template-columns:1fr}.pair{padding:12px}}
</style><main><h1>UK Mesh DEV · Guided repeater setup</h1>
<p>Local browser fixtures with Web Serial and account data simulated. Each pair uses the same site build, viewport, contrast setting and reduced motion. Mobile screens include the full scroll area. Open an image for its original resolution.</p>
<nav>${pairs.map(([id,view,style])=>`<a href="#view-${id}">${view.split(' ')[0]} · ${style}</a>`).join('')}<a href="#states">Setup and verification</a></nav>
${pairs.map(([id,view,style])=>`<section class="pair ${id.startsWith('390')?'phone':''}" id="view-${id}">
<h2>UK Mesh DEV · ${view}<span>${style} · Reduced motion</span></h2>
<div class="compare">${figure('login-'+id,'Owner sign-in')}${figure('wizard-'+id,'Guided flasher')}</div>
<div>${figure('boards-'+id,'Choose a board')}${figure('pending-'+id,'Owner dashboard')}</div>
</section>`).join('')}
<section id="states"><h2>Setup and verification</h2><div>${frames.map(item=>figure(...item)).join('')}</div></section>
</main></html>`;
const index=join(directory,'index.html');
await writeFile(index,html);
const browser=await launch();
try {
  const page=await browser.newPage({viewport:{width:3000,height:1800}});
  await page.route(/^https?:/,route=>route.abort());
  await page.goto(pathToFileURL(index).href);
  await page.evaluate(async()=>{
    for (const im of document.images) await im.decode();
    document.querySelector('main').style.maxWidth='none';
    for(const section of document.querySelectorAll('section.pair'))section.lastElementChild.hidden=true;
  });
  for(const [id] of pairs) {
    const pair=page.locator('#view-'+id);
    await pair.locator('div:last-child').evaluate(div=>div.style.display='none');
    await pair.screenshot({path:join(directory,'comparison-'+id+'.png')});
  }
  console.log('Verified '+images.size+' local captures and produced '+pairs.length+' side-by-side comparisons.');
} finally { await browser.close(); }
