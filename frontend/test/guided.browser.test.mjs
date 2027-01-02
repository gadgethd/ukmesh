import test,{before,after} from 'node:test';
import assert from 'node:assert/strict';
import { readdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import AxeBuilder from '@axe-core/playwright';
import { boards } from '../src/features/mcrs/release.mjs';
import { admin,build,expect,key,launch,openPage,password,root,ssid,status,wifi } from './guidedFixture.mjs';

let browser;
before(async()=>{browser=await launch()});
after(async()=>{await browser?.close()});
async function setup(t,opts) {
  const app=await openPage(browser,opts);
  t.after(async()=>{await app.context.close()});
  return app;
}
const writes=commands=>commands.filter(cmd=>/^(?:set |unset |mqtt restart|reboot|region (?:put |allowf |default ))/.test(cmd));
const field=(page,label)=>page.getByLabel(label,{exact:true});
const tick=(page,name)=>page.getByRole('checkbox',{name});
async function details(app,index=0,remote=false) {
  const {page,click,step}=app;
  await app.go(remote?'/flash?mode=remote':'/flash');
  await click('Antenna attached');await step('board');
  await click('Select '+boards[index].name);
  await expect(page.getByRole('radio').nth(index)).toBeChecked();
  await click('Continue');await step('details');
  await field(page,'Repeater name').fill('West Hill');
  await field(page,'Admin password').fill(admin);
  await field(page,'Confirm admin password').fill(admin);
  assert.equal(await tick(page,/Power saving/).isChecked(),remote);
  await click('Continue');await step('flash');
  await expect(app.button('Flash MCRS')).toBeDisabled();
  await tick(page,/I checked the board model, attached the antenna and backed up anything I need/).check();
}
async function flash(app,remote=false) {
  await app.click('Flash MCRS');await app.step('boot');
  await app.click('Connect and check');await app.step(remote?'location':'wifi');
  assert.equal((await app.fixture()).flashes.length,1);
}

test('Home with a fresh chooser, real pinned image, account, one-time password and signed reporting',async t=>{
  const app=await setup(t);
  const {page,click,step,button,fixture,configure,state,capture}=app;
  await details(app);
  await configure({cancel:true});
  await click('Flash MCRS');await expect(page.locator('.guided-feedback')).toContainText('No port was selected');
  state.corrupt=true;
  await click('Flash MCRS');await expect(page.locator('.guided-feedback')).toContainText('Nothing was written');
  assert.equal((await fixture()).flashes.length,0);state.corrupt=false;
  await flash(app);
  await expect(tick(page,/Connect to Wi-Fi/)).toBeChecked();
  await field(page,'Wi-Fi network name').fill(ssid);await field(page,'Wi-Fi password').fill(wifi);
  await click('Continue');await step('location');
  await click('Continue');await step('network');
  await expect(tick(page,/Report to UK Mesh/)).toBeChecked();
  await field(page,'Owner username (optional)').fill('occupied');
  await page.getByRole('combobox',{name:/Reporting area/}).selectOption('LHR');
  await expect(page.locator('.guided-task')).toContainText('username is unavailable');
  await expect(button('Continue')).toBeDisabled();
  assert.deepEqual(writes((await fixture()).commands),[]);
  await field(page,'Owner username (optional)').fill('just-taken');
  await expect(page.locator('.guided-task')).toContainText('Username available');
  await capture('account');
  await click('Continue');await step('review');
  await expect(field(page,'Wi-Fi password')).toHaveAttribute('type','password');
  await click('Show admin password');
  await expect(field(page,'Admin password')).toHaveValue(admin);
  await expect(field(page,'Wi-Fi password')).toHaveAttribute('type','password');
  await click('Hide admin password');
  await capture('review-profile');
  await configure({key:'AC'.repeat(32)});
  await click('Apply settings');await expect(page.locator('.guided-feedback')).toContainText('different identity');
  assert.deepEqual(writes((await fixture()).commands),[]);
  await configure({key});
  await click('Apply settings');await step('proof');
  await click('Prove ownership');await expect(page.locator('.guided-feedback')).toContainText('username is unavailable');
  await click('Back');await step('network');
  await field(page,'Owner username (optional)').fill('test-owner');
  await click('Continue');await step('proof');
  await click('Prove ownership');await step('password');
  await click('Get my password');await expect(button('Copy password')).toBeVisible();
  await expect(button('Connect to UK Mesh')).toBeDisabled();
  await expect(field(page,'Owner password')).toHaveAttribute('type','password');
  await capture('one-time');
  const leave=page.waitForEvent('dialog').then(async dialog=>{assert.match(dialog.message(),/Nobody can issue another/);await dialog.dismiss()});
  await page.locator('a[href="/login"]').first().evaluate(link=>link.click());
  await leave;
  await expect(button('Copy password')).toBeVisible();
  await click('Show owner password');await expect(field(page,'Owner password')).toHaveValue(password);
  await click('Hide owner password');
  await click('Copy password');
  assert.equal(await page.evaluate(()=>navigator.clipboard.readText()),password);
  await page.evaluate(()=>navigator.clipboard.writeText(''));
  const downloadPromise=page.waitForEvent('download');
  await click('Download sign-in details');
  const download=await downloadPromise;
  assert.ok((await readFile(await download.path(),'utf8')).includes(password));
  await download.delete();
  assert.equal(state.activations,0);assert.equal(state.deliveries,1);
  await tick(page,/I have saved/).check();
  await click('Connect to UK Mesh');await step('waiting');
  await expect(page.locator('.guided-status')).toContainText('Connected, waiting for the first received packet');
  await capture('waiting');
  state.fresh=true;
  await expect(page.locator('.guided-milestones li').nth(3)).toContainText('Yes');
  await expect(page.locator('.guided-milestones li').last()).toContainText('Waiting');
  state.reception=true;
  await expect(page.locator('.guided-status')).toContainText('Private verification has started');
  const usb=await fixture();
  assert.equal(usb.settings['mqtt.1.host'],'wss://dev.ukmesh.com/mqtt-device');
  assert.equal(usb.settings['mqtt.1.auth'],'device');
  for(const field of ['password','username','auth.audience'])assert.equal(usb.settings['mqtt.1.'+field],'');
  assert.equal(usb.settings.tx,'14');assert.equal(usb.settings.dutycycle,'10');
  assert.equal(usb.settings.radio,'869.618,62.500,8,8');
  assert.equal(usb.commands.filter(v=>v==='reboot').length,1);
  assert.ok(usb.chooser>=8);assert.equal(usb.flashes.length,1);
  assert.equal(usb.geo,0);assert.equal(usb.settings.lat,'52.400000');
  assert.equal(state.activations,1);assert.deepEqual(state.actions,['availability','availability','start','availability','start','prove','credentials','activate']);
  await app.check();
});

for (const remote of [true,false]) test(remote?'Remote saves a precise location with no display and no Wi-Fi':'Offline Home leaves the old location, skips UK Mesh and will only read after an interrupted reboot',async t=>{
  const index=remote?2:1;
  const app=await setup(t,{board:boards[index]});
  const {page,step,click,fixture,configure,capture}=app;
  await details(app,index,remote);
  if (remote) {
    await click('Buttons');
    await expect(page.locator('.hardware-caption h3')).toContainText('USER');
    await expect(page.locator('.guided-hardware')).toHaveAttribute('data-display','off');
    await capture('stick-buttons');
  }
  await flash(app,remote);
  if(!remote){
    await tick(page,/Connect to Wi-Fi/).uncheck();
    await click('Continue');await step('location');
  } else {
    await tick(page,/Share a public location/).check();
    await page.locator('.guided-map').waitFor();
    await expect(page.locator('.guided-map')).toContainText('home address private');
    const canvas=page.locator('.guided-map canvas.maplibregl-canvas');
    await canvas.waitFor();
    await canvas.click();
    await expect(page.locator('.guided-pin')).toBeVisible();
    await click('Clear pin');
    await expect(field(page,'Latitude')).toHaveValue('');
    await field(page,'Latitude').fill('55.423123');await field(page,'Longitude').fill('-2.144');
    await expect(page.locator('.guided-pin')).toBeVisible();
  }
  await click('Continue');await step('review');
  await expect(page.locator('.guided-review')).toContainText('Reporting off');
  if(!remote)await configure({disconnect:'reboot'});
  await click('Apply settings');
  if(!remote){
    await step('verify');
    await expect(page.getByRole('alert')).toContainText('No reply');
    await configure({disconnect:null});
    await click('Check again');
  }
  await step('done');
  const usb=await fixture();
  assert.equal(usb.settings['radio.rxgain'],String(!remote));
  assert.equal(usb.settings['wifi.ssid'],'');
  assert.equal(usb.settings['mqtt.1.host'],undefined);
  assert.equal(usb.settings.lat,remote?'55.423123':'52.400000');
  assert.equal(usb.settings.lon,remote?'-2.144000':'-1.800000');
  assert.equal(usb.commands.filter(cmd=>cmd==='reboot').length,1);
  assert.equal(usb.commands.some(cmd=>cmd==='wifi status'||cmd.startsWith('mqtt ')),false);
  assert.equal(usb.geo,0);
  assert.deepEqual(app.state.actions,[]);
  await app.check();
});


test('Interrupted Wi-Fi can be corrected without repeating the profile or starting registration',async t=>{
  const app=await setup(t,{webgl:false});
  const {page,step,click,fixture,configure,button}=app;
  await details(app);await flash(app);
  await field(page,'Wi-Fi network name').fill(ssid);
  await field(page,'Wi-Fi password').fill(wifi);
  await click('Continue');await step('location');
  await click('Continue');await step('network');
  await page.getByRole('combobox',{name:/Reporting area/}).selectOption('LHR');
  await click('Continue');await step('review');
  await configure({wifi:false});
  await click('Apply settings');await step('verify');
  await expect(page.locator('.guided-feedback')).toContainText('no working Wi-Fi address');
  const before=(await fixture()).commands.length;
  await click('Correct Wi-Fi');await step('correct');
  await expect(field(page,'Wi-Fi password')).toHaveValue('');
  await field(page,'Wi-Fi network name').fill('Changed network');
  await field(page,'Wi-Fi password').fill(wifi);
  await expect(field(page,'Wi-Fi password')).toHaveAttribute('type','password');
  await expect(button('Save Wi-Fi and restart')).toBeDisabled();
  await tick(page,/Replace the saved network/).check();
  await configure({wifi:true,clock:false});
  await click('Save Wi-Fi and restart');await step('verify');
  await click('Check again');
  await expect(page.locator('.guided-feedback')).toContainText('Wi-Fi connected. Waiting for the repeater clock');
  await expect(button('Correct Wi-Fi')).toHaveCount(0);
  await configure({clock:true});
  await step('proof');
  const usb=await fixture();
  assert.deepEqual(writes(usb.commands.slice(before)).map(c=>c.split(' ').slice(0,2).join(' ')),
    ['unset wifi.ssid','set wifi.pass','set wifi.ssid','reboot']);
  assert.equal(usb.settings['wifi.ssid'],'Changed network');
  assert.equal(usb.flashes.length,1);
  assert.deepEqual(app.state.actions,[]);
  await app.check();
});

async function connect(app,path) {
  await app.go(path);
  await app.click('Antenna attached');await app.step('connect');
  await app.click('Connect by USB');
}
async function register(app) {
  await connect(app,'/flash?mode=register');
  await app.step('network');
  await app.page.getByRole('combobox',{name:/Reporting area/}).selectOption('LHR');
  await app.click('Continue');await app.step('proof');
  await app.click('Prove ownership');
}

test('Username feedback follows the current value, keeps focus and allows recovery',async t=>{
  let attempts=0;
  const app=await setup(t,{webgl:false,width:390,height:844,api:async(route,path)=>{
    if(path!=='/api/device-enrollment/availability')return false;
    const {handle}=route.request().postDataJSON();
    if(handle!=='retry-owner'||attempts++)return false;
    await route.fulfill({status:503,json:{error:'unavailable'}});
    return true;
  }});
  const {page,button}=app;
  await connect(app,'/flash?mode=register');
  await app.step('network');
  const input=field(page,'Owner username (optional)');
  const feedback=page.locator('.guided-availability');
  await input.fill('wrong name');
  await expect(input).toHaveAttribute('aria-invalid','true');
  await expect(input).toHaveAccessibleDescription(/Start with a lowercase letter/);
  await input.fill('occupied');
  await expect(feedback).toContainText('Checking username');
  await expect(button('Continue')).toBeDisabled();
  await expect(input).toHaveAccessibleDescription(/username is unavailable/);
  await expect(input).toBeFocused();
  await expect(input).toHaveAttribute('aria-invalid','true');
  const colours=()=>input.evaluate(el=>{
    const s=getComputedStyle(el);
    return [s.borderTopColor,s.outlineColor,s.outlineStyle];
  });
  const danger=await colours();
  assert.equal(danger[0],danger[1]);
  assert.equal(danger[2],'solid');
  assert.equal(danger[0],await feedback.evaluate(el=>getComputedStyle(el).color));
  await expect(feedback.locator('svg')).toBeVisible();
  await input.fill('retry-owner');
  await expect(feedback).toContainText('Couldn’t check');
  await expect(input).toHaveAttribute('aria-invalid','false');
  await expect(button('Continue')).toBeDisabled();
  await app.click('Try again');
  await expect(feedback).toContainText('Username available');
  assert.notEqual((await colours())[0],danger[0]);
  await expect(button('Continue')).toBeEnabled();
  await input.fill('');
  await expect(feedback).toBeEmpty();
  await expect(button('Continue')).toBeEnabled();
  assert.equal(attempts,2);
  assert.deepEqual(writes((await app.fixture()).commands),[]);
  await app.check();
});

test('Register existing as a signed-in owner, no second password or profile write',async t=>{
  const app=await setup(t,{owner:'test-owner',webgl:false});
  await register(app);
  await app.step('waiting');
  assert.equal(app.state.start.expectedOwner,'test-owner');
  assert.equal(app.state.start.handle,undefined);
  const usb=await app.fixture();
  assert.equal(usb.settings['mqtt.1.auth'],'device');
  assert.ok(writes(usb.commands).every(cmd=>cmd.startsWith('set mqtt.1.')||cmd==='mqtt restart'));
  assert.deepEqual(app.state.actions,['start','prove','activate']);
  assert.equal((await app.fixture()).flashes.length,0);
  await app.check();
});
test('One-hour DEV registration explains deletion before proof, shows the same deadline and expires',async t=>{
  const app=await setup(t,{owner:'fixture-owner',webgl:false});
  const {page,state,click,step,capture}=app;
  state.temporary=true;
  await page.clock.install();
  const stamp=minutes=>new Date(Date.now()+minutes*60_000).toISOString();
  const expiresAt=stamp(42);
  state.verification=status('probation',{nextCheck:null,registeredAt:stamp(-18),activatedAt:stamp(-17),
    authenticatedAt:stamp(-16),firstRxAt:stamp(-12),lastRxAt:stamp(-1),expiresAt,distinctReceptions:5});
  await app.go('/flash?mode=register');
  await expect(page.locator('.guided-task')).toContainText('One-hour DEV test.');
  await click('Antenna attached');await step('connect');await click('Connect by USB');await step('network');
  await expect(page.locator('.guided-task')).toContainText('DEV removes each new observer after one hour');
  await page.getByRole('combobox',{name:/Reporting area/}).selectOption('LHR');
  await click('Continue');await step('proof');
  await expect(page.locator('.guided-task')).toContainText('one hour from USB proof');
  await expect(page.locator('.guided-task')).toContainText('same public key won’t restart the timer');
  state.reception=true;state.fresh=true;
  await click('Prove ownership');await step('waiting');
  await expect(page.locator('.guided-status')).toContainText('Your DEV reports stay private.');
  await expect(page.locator('.guided-task time')).toHaveAttribute('datetime',expiresAt);
  const shown=await page.locator('.guided-task time').innerText();
  assert.ok(shown.endsWith(expiresAt.slice(11,19)+' UTC'));
  await expect(page.locator('.hardware-drawing')).toHaveCSS('overflow','hidden');
  await capture('temporary-waiting');
  await page.clock.fastForward(43*60_000);
  await expect(page.getByText(/one-hour DEV registration has expired/)).toBeVisible();
  await expect(page.locator('.guided-milestones')).toHaveCount(0);
  // A second browser can log in before expiry without rewinding the flasher's clock.
  await app.check();
  await app.context.close();
  const portal=await setup(t,{owner:state.owner,webgl:false});
  portal.state.verification=state.verification;
  portal.state.temporary=state.temporary;
  portal.state.setupName=state.setupName;
  await portal.page.clock.install();
  await portal.go('/login');
  const panel=portal.page.locator('.observer-check');
  await expect(panel.getByRole('heading')).toHaveText('One-hour DEV test',{timeout:45000});
  await expect(panel.locator('p strong time')).toHaveAttribute('datetime',expiresAt);
  await expect(panel.locator('p strong time')).toHaveText(shown);
  await expect(panel).not.toContainText('24 hours');
  await expect(panel.locator('progress')).toHaveCount(0);
  await expect(panel).toContainText('Distinct receptions this hour');
  assert.equal(state.setupName,'Field test');
  await expect(portal.page.locator('.owner-manage > summary')).toContainText('Field test');
  await expect(portal.page.locator('.owner-share')).toHaveCount(0);
  await portal.page.locator('.owner-manage > summary').click();
  await expect(portal.page.locator('.owner-manage')).not.toContainText('Active · last 14 days (0)');
  await expect(portal.page.getByRole('button',{name:'View Field test'})).toBeVisible();
  await portal.capture('temporary-owner');
  await portal.page.clock.fastForward(43*60_000);
  await expect(portal.page.getByText(/one-hour DEV registration has expired/)).toBeVisible();
  await expect(panel).toHaveCount(0);
  await expect(portal.page.getByRole('link',{name:'Register the repeater again'})).toHaveAttribute('href','/flash?mode=register');
  portal.state.owner=null;
  portal.state.staleSession=true;
  const previousActions=portal.state.actions.slice();
  await portal.page.getByRole('link',{name:'Register the repeater again'}).click();
  await expect(portal.page.locator('.guided-task')).toContainText('One-hour DEV test.');
  assert.equal(portal.state.staleSession,false);
  assert.deepEqual(portal.state.actions,previousActions);
  assert.equal(portal.state.deliveries,0);
  await portal.check();
});

test('Explicit migration test stays private until an operator checks the cutover',async t=>{
  const app=await setup(t,{owner:'existing-owner',webgl:false});
  await connect(app,'/flash?mode=migrate');
  await app.step('network');
  await expect(app.page.locator('.guided-task')).toContainText('DEV migration rehearsal');
  await app.page.getByRole('combobox',{name:/Reporting area/}).selectOption('LHR');
  await app.click('Continue');await app.step('proof');
  assert.deepEqual(writes((await app.fixture()).commands),[]);
  app.state.reception=true;
  await app.click('Prove ownership');await app.step('waiting');
  assert.equal(app.state.start.operation,'migrate');
  assert.equal(app.state.start.expectedOwner,'existing-owner');
  await expect(app.page.locator('.guided-status')).toContainText('operator must complete the cutover');
  assert.equal(app.state.deliveries,0);
  assert.deepEqual(app.state.actions,['start','prove','activate']);
  await app.check();
});
test('A lost MQTT restart reply only offers a read-only slot and identity check',async t=>{
  const app=await setup(t,{owner:'test-owner',webgl:false});
  await connect(app,'/flash?mode=register');
  await app.step('network');
  await app.page.getByRole('combobox',{name:/Reporting area/}).selectOption('LHR');
  await app.click('Continue');await app.step('proof');
  await app.configure({disconnect:'mqtt restart'});
  await app.click('Prove ownership');await app.step('reportCheck');
  const before=writes((await app.fixture()).commands);
  await app.configure({disconnect:null,key:'C3'.repeat(32)});
  await app.click('Check slot 1');
  await expect(app.page.getByRole('alert')).toContainText('different identity');
  await app.configure({key});
  await app.click('Check slot 1');await app.step('waiting');
  assert.deepEqual(writes((await app.fixture()).commands),before);
  assert.equal(app.state.activations,1);
  await app.check();
});
test('Lost delivery is permanent, no activation, no replacement button, no technical details in the UI',async t=>{
  const app=await setup(t,{webgl:false});
  app.state.lost=true;
  await register(app);
  await app.step('password');
  await app.click('Get my password');
  await expect(app.page.locator('.guided-task')).toContainText('no way to recover or replace it');
  await expect(app.page.locator('.guided-task')).not.toContainText(key);
  await expect(app.button('Get my password')).toHaveCount(0);
  assert.equal(app.state.generated,true);
  assert.equal(app.state.deliveries,1);
  assert.deepEqual(writes((await app.fixture()).commands),[]);
  await app.check();
});
test('A proved but never issued password can only finish on the matching USB identity',async t=>{
  const app=await setup(t,{webgl:false});
  app.state.pending={username:'test-owner',device:createHash('sha256').update(key).digest('hex'),expires:Date.now()+300_000,
    id:'fixture-id',iata:'LHR'};
  app.state.username='test-owner';
  await app.go('/flash?mode=register');
  await app.configure({key:'FF'.repeat(32)});
  await app.click('Antenna attached');await app.click('Connect by USB');
  await expect(app.page.locator('.guided-feedback')).toContainText('unfinished registration');
  await app.configure({key});await app.click('Connect by USB');await app.step('password');
  await app.click('Get my password');
  await expect(app.button('Copy password')).toBeVisible();
  assert.deepEqual(app.state.actions,['credentials']);
  assert.deepEqual(writes((await app.fixture()).commands),[]);
  await app.check();
});
test('Owner dashboard proof-only link does not publish, reflash or change settings',async t=>{
  const app=await setup(t,{owner:'fixture-owner',webgl:false});
  await connect(app,'/login?view=link-repeater');
  await app.step('proof');
  await app.click('Verify and link');await app.step('linked');
  assert.equal(app.state.start.operation,'link');
  assert.deepEqual(app.state.actions,['start','prove']);
  const usb=await app.fixture();
  assert.equal(usb.flashes.length,0);assert.deepEqual(writes(usb.commands),[]);
  assert.ok(usb.commands.some(value=>value.startsWith('mqtt enroll ')));
  await app.check();
});
test('Existing unsupported firmware gives a manual option. Update uses a compatibility hold and never writes',async t=>{
  const app=await setup(t,{version:'0.3.2',webgl:false});
  await connect(app,'/flash?mode=register');
  await expect(app.page.locator('.guided-feedback')).toContainText('has not been qualified');
  await expect(app.page.locator('.guided-feedback a').first()).toHaveAttribute('href','/flash?mode=manual');
  assert.deepEqual(writes((await app.fixture()).commands),[]);
  await app.go('/flash?mode=manual');
  await expect(app.page.locator('.guided-mcrs')).toHaveCount(0);
  await expect(app.page.locator('.mcrs-page')).toBeVisible();
  await app.go('/flash?mode=update');
  await app.configure({build});
  await app.click('Antenna attached');await app.click('Connect by USB');await app.step('version');
  await expect(app.page.locator('.guided-task')).toContainText('Compatibility hold');
  await expect(app.button('Review update')).toHaveCount(0);
  await app.capture('update-hold');
  assert.deepEqual(writes((await app.fixture()).commands),[]);
  assert.equal((await app.fixture()).flashes.length,0);
  assert.deepEqual(app.state.actions,[]);
  await app.check();
});


test('Time-based owner guidance for registered, probation, extended, review, verified and blocked states',async t=>{
  const app=await setup(t,{owner:'fixture-owner'});
  const {page,state,capture}=app;
  for(const [kind,label] of [['registered','Waiting for sign-in'],['probation','Verification in progress'],
    ['extended','Verification extended'],['review','In review'],['trusted','Verified'],
    ['quarantined','Reporting paused'],['revoked','Access revoked']]){
    state.verification=status(kind);
    await app.go('/login');
    const panel=page.locator('.observer-check');
    await expect(panel.getByRole('heading')).toHaveText(label);
    for(const word of ['Last sign-in','Last status','Last accepted packet'])await expect(panel).toContainText(word);
    if(['extended','probation','review'].includes(kind)){
      await expect(panel.locator('progress')).toHaveCount(1);
      await expect(panel).toContainText('Next check');
      await expect(panel).toContainText('measures time only');
    }
    if(kind==='extended')await expect(panel).toContainText('Offline');
    if(kind==='trusted')await expect(panel).toContainText('Verified on');
    await expect(panel).not.toContainText('witness');
    await expect(page.locator('body')).not.toContainText('use the same MQTT username');
    if(!['revoked','quarantined'].includes(kind))await capture('owner-'+kind);
  }
  await app.check();
});
test('Guide playback, drag, keyboard rotation and orientation reset with the 3D canvas',async t=>{
  const app=await setup(t,{motion:true});
  const {page,click}=app;
  await app.go();
  const guide=page.locator('.guided-hardware');
  await expect(guide).toHaveClass(/has-model/);
  const canvas=guide.locator('canvas');
  await expect(canvas).toBeVisible();
  const rect=await canvas.boundingBox();
  const elapsed=()=>page.locator('.guided-hardware .illustration').evaluate(el=>el.getAnimations()[0]?.currentTime);
  await click('Threaded');
  const start=await elapsed();
  assert.equal(typeof start,'number');
  await page.mouse.move(rect.x+70,rect.y+75);await page.mouse.down();
  await page.mouse.move(rect.x+142,rect.y+120,{steps:4});await page.mouse.up();
  await expect(app.button('Reset view')).toBeVisible();
  await expect(guide).toHaveAttribute('data-paused','false');
  assert.ok(await elapsed()>start);
  await click('Reset view');await expect(app.button('Reset view')).toHaveCount(0);
  await click('Pause animation');await page.waitForTimeout(150);
  const frozen=await elapsed();await page.waitForTimeout(200);
  assert.equal(await elapsed(),frozen);
  await canvas.focus();await page.keyboard.press('ArrowLeft');
  await expect(app.button('Reset view')).toBeVisible();
  await page.keyboard.press('Home');await expect(app.button('Reset view')).toHaveCount(0);
  await click('Clip-on');await click('Replay this step');
  await expect(guide).toHaveAttribute('data-scene','snap');
  await expect(guide).toHaveAttribute('data-paused','false');
  await expect(guide).toHaveAttribute('data-scene','type',{timeout:13_000});
  await click('Pause animation');
  await expect(page.locator('.guided-hardware .aerial-waves.three-only')).toHaveCount(1);
  await app.check();
});
test('A reduced-motion, keyboard and SVG path remains usable without a WebGL context or Web Serial',async t=>{
  const app=await setup(t,{webgl:false,serial:false,contrast:true,width:390,height:844});
  const {page,click}=app;
  await app.go();
  await expect(page.locator('.guided-mcrs')).toHaveCSS('--observer-contrast','1');
  await expect(page.locator('.guided-hardware')).toHaveAttribute('data-paused','true');
  await expect(page.locator('.guided-hardware canvas')).toBeHidden();
  const compatibility=page.locator('.guided-compatibility');
  await expect(compatibility).toContainText('Web Serial');
  await expect(compatibility).toBeInViewport({ratio:1});
  assert.ok((await compatibility.boundingBox()).y < (await page.locator('#guided-task-title').boundingBox()).y);
  for (const link of await page.locator('.guided-links a').all()) assert.ok((await link.boundingBox()).height>=44);
  await click('Clip-on');await app.capture('fallback',true);
  await click('Antenna attached');await app.step('board');
  await page.getByRole('radio').first().focus();
  await page.keyboard.press('Space');await page.keyboard.press('ArrowDown');
  await expect(app.button('Select '+boards[1].name)).toHaveAttribute('aria-pressed','true');
  await page.keyboard.press('ArrowDown');
  await expect(app.button('Select '+boards[2].name)).toHaveAttribute('aria-pressed','true');
  await expect(page.locator('.guided-hardware .physical').first()).toBeVisible();
  await app.check();
});
test('Compiled guide uses local assets, with no reference-site dependencies',async()=>{
  const dir=join(root,'assets');
  const files=(await readdir(dir)).filter(f=>/\.(js|css|html|json|txt|svg)$/.test(f));
  assert.ok(files.some(f=>f.startsWith('GuidedFlasher-')));
  // The deployed topology archive contains existing repeater display names
  // with domain text. Exempt only exact literal names from that public file,
  // only in the topology chunk. Check every URL and the entire flasher.
  const archive=process.env.UKMESH_GLASS_ARCHIVE;
  const labels=archive?JSON.parse(await readFile(join(archive,'repeater-paths.json'),'utf8')).nodes
    .map(node=>node.name).filter(label=>/^nemesh\.uk [A-Za-z0-9 ._-]+$/i.test(label)):[];
  for(const name of files) {
    let content=await readFile(join(dir,name),'utf8');
    if (name.startsWith('TopologyPage-')) {
      assert.doesNotMatch(content,/(?:https?:|wss?:)?\/\/[^\s/"'`]*nemesh\.uk/i);
      for (const label of labels) content=content.replaceAll('name:`'+label+'`','name:`relay`');
    }
    assert.ok(!/\bn\s*e\s*m\s*e\s*s\s*h\b|meshcore-teesside|nemesh\.uk|teesside-site/i.test(content),name);
  }
});

for(const [width,height,contrast,variant=''] of [
  [1440,900,false],[1280,800,true],[390,844,false],[3840,2160,true],[320,730,true],
  [1440,900,true,'-contrast'],[390,844,true,'-contrast'],[3840,2160,false,'-standard'],
]) {
  const label=width+variant;
  test('Layout, contrast and focus at '+width+'px'+variant,async t=>{
    const app=await setup(t,{width,height,contrast,webgl:width>320});
    await app.go();
    const {page,capture,click,step}=app;
    if(width>320)await expect(page.locator('.guided-hardware')).toHaveClass(/has-model/);
    assert.equal(await page.evaluate(()=>matchMedia('(prefers-contrast: more)').matches),contrast);
    if(contrast)await expect(page.locator('.guided-mcrs')).toHaveCSS('--observer-contrast','1');
    const levels=[];
    async function layout() {
      const rect=await page.evaluate(()=>{
        const main=document.querySelector('#site-main');
        const panel=document.querySelector('.guided-layout');
        const stage=document.querySelector('.guided-hardware');
        const actions=document.querySelector('.guided-actions button:last-child');
        const body=document.documentElement;
        return {x:Math.max(body.scrollWidth-body.clientWidth,main.scrollWidth-main.clientWidth),
          bottom:actions.getBoundingClientRect().bottom+main.scrollTop+window.scrollY,
          stage:stage.getBoundingClientRect().right,width:panel.getBoundingClientRect().width};
      });
      assert.ok(rect.x<=1,JSON.stringify(rect));
      assert.ok(rect.stage<=width,JSON.stringify(rect));
      levels.push(rect.bottom);
    }
    await page.evaluate(()=>document.fonts.ready);
    assert.equal(await page.evaluate(()=>matchMedia('(prefers-reduced-motion: reduce)').matches),true);
    await layout();await capture('wizard-'+label,width<500);
    if(width===1440||width===390){
      const report=await new AxeBuilder({page}).include('.guided-mcrs').withTags(['wcag2a','wcag2aa','wcag21aa']).analyze();
      assert.deepEqual(report.violations.map(v=>[v.id,v.nodes.map(n=>n.target.join(' ')).slice(0,2)]),[]);
    }
    await click('Antenna attached');await step('board');
    await expect(page.locator('#guided-task-title')).toBeFocused();
    await expect.poll(async()=> (await page.locator('#guided-task-title').boundingBox()).y).toBeGreaterThan(52);
    await layout();await capture('boards-'+label,width<500);
    await click('Select '+boards[0].name);await click('Continue');
    await step('details');await layout();
    if(width>=1280)assert.ok(Math.max(...levels)-Math.min(...levels)<=3,'Action heights '+levels.join(', '));
    if(width===390||width===1440||width===3840) {
      await app.go('/login');
      await expect(page.getByRole('heading',{name:'Owner sign-in'})).toBeVisible({timeout:width===3840?25_000:10_000});
      await capture('login-'+label,width<500);
      app.state.owner='test-owner';
      app.state.verification=status('probation');
      await app.go('/login');
      await expect(page.locator('.observer-check')).toBeVisible({timeout:width===3840?25_000:10_000});
      await capture('pending-'+label,width<500);
    }
    await app.check();
  });
}
