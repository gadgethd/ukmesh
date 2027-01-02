import { boards, type Board } from '../firmware.js';
import { compareVersions, releaseNumber } from '../release.mjs';
import { checkDevice, expectOk, readPublicKey, readWifiStatus, serialText, signChallenge } from '../serial.js';
import { repeaterSettingsError, requiredIata, type RepeaterSettings } from '../settings.js';
import { devPacketTopic } from '../../../config/mcrsBroker.js';
import { type Command, type Peek, withConsole } from './console.mjs';
import { type Display, readDisplay } from './hardware/oled.mjs';
import { SetupError, wait } from './safety.mjs';
import manifest from './setup.json';

export const publicSetup = typeof __UKMESH_PUBLIC_GUIDED__ !== 'undefined' && __UKMESH_PUBLIC_GUIDED__;
export const signedUrl = publicSetup ? 'wss://www.ukmesh.com/mqtt-device' : 'wss://dev.ukmesh.com/mqtt-device';
const packetTopic = publicSetup ? 'meshcore/{IATA}/{PUBLIC_KEY}/packets' : devPacketTopic;
export const setupBuild='0.3.1+'+manifest.revision.slice(0,8);
export type Radio = { board: Board; build: string; key: string; display?: Display };
export type Profile = RepeaterSettings & { powerSaving:boolean; wifi:boolean; location:boolean };
export type ProfileCheck = Omit<Profile,'wifiPassword'|'adminPassword'|'confirmPassword'>;
export const emptyProfile:Profile={
  name:'',ssid:'',wifiPassword:'',adminPassword:'',confirmPassword:'',latitude:'',longitude:'',
  region:'',ownerInfo:'',iata:'',powerSaving:false,wifi:true,location:false,
};

export function validateProfile(profile:Profile) {
  const error=repeaterSettingsError(profile,profile.wifi,false);
  if (error) return error;
  if (profile.location && (!profile.latitude || !profile.longitude)) return 'Place a pin, enter both coordinates or turn off location.';
}

export const coordinate=(value:number)=>{
  const fixed=value.toFixed(6);
  return fixed==='-0.000000'?'0.000000':fixed;
};

export async function identify(command:Command, expected?:Radio, allowNewVersion=false):Promise<Radio> {
  const build=(await command('version',s=>s.startsWith('MCRS '),'the MCRS version')).slice(5);
  if (!releaseNumber(build) || compareVersions(build,'0.3.0')<0) {
    throw new SetupError('This firmware can’t confirm its model and version. Use manual setup or choose a supported firmware installation.','unsupported');
  }
  const model=await command('board',line=>line.startsWith('Heltec '),'the board model');
  const board=boards.find(b=>b.model===model);
  if (!board) throw new SetupError('This is not a supported Heltec board. Check the model and USB port.','unsupported');
  const key=await readPublicKey(command);
  if (expected && (key!==expected.key || board!==expected.board)) {
    throw new SetupError('The connected repeater has a different identity or model. Reconnect the original device.');
  }
  if (expected && !allowNewVersion && expected.build!==build) {
    throw new SetupError('The running version has changed. Check this repeater again before continuing.');
  }
  return {board,build,key};
}

async function screen(radio:Radio,peek:Peek) {
  return radio.board.id==='heltec-wsl3'?radio:{...radio,display:await readDisplay(peek,radio.key)};
}
export async function inspect(port:SerialPort,expected?:Radio,signal?:AbortSignal) {
  return withConsole(port,async(command,peek)=>screen(await identify(command,expected,true),peek),8000,signal);
}

export function requireSetupBuild(radio:Radio,board?:Board) {
  if (board && board!==radio.board) throw new SetupError('The printed model and the running board model must match. Check the board and port.');
  if (radio.build!==setupBuild) throw new SetupError('This firmware has not been qualified for UK Mesh USB signing and broker certificate checks. You can use manual setup or choose a supported firmware installation.','unsupported');
}

async function get(command:Command,key:string) {
  return (await command('get '+key,line=>line.startsWith('> '),'setting '+key)).slice(2);
}
const save=(command:Command,message:string,label:string)=>command(message,expectOk,label);

export async function writeProfile(command:Command,expected:Radio,p:Profile,progress:(label:string)=>void) {
  const error=validateProfile(p);
  if (error) throw new SetupError(error);
  requireSetupBuild(await identify(command,expected));
  // Never bring a second service online with freshly entered credentials.
  if (p.wifi && (await get(command,'mqtt.2.host') || await get(command,'mqtt.3.host'))) {
    throw new SetupError('There is another service in MQTT slot 2 or 3. Review those settings manually before changing Wi-Fi. Nothing was written.');
  }
  progress('Clearing the old network and reporting slot');
  await save(command,'unset mqtt.1','clearing the previous reporting slot');
  await save(command,'unset wifi.ssid','clearing the Wi-Fi network');
  await save(command,'unset wifi.pass','clearing the previous Wi-Fi password');
  progress('Saving your repeater and UK radio settings');
  await save(command,'set password '+p.adminPassword,'saving the admin password');
  await save(command,'set name '+p.name,'saving the repeater name');
  await save(command,'set radio 869.618,62.5,8,8','setting EU/UK Narrow');
  await save(command,'set tx 14','setting transmit power');
  await save(command,'set dutycycle 10','setting the duty cycle');
  await save(command,'set repeat on','enabling repeating');
  const gain=String(!p.powerSaving);
  if (await get(command,'radio.rxgain')!==gain) {
    await command('set radio.rxgain '+gain,expectOk,'setting power saving',{key:'radio.rxgain',value:gain});
  }
  if (p.region) {
    await save(command,'region put '+p.region,'adding the routing region');
    await save(command,'region allowf '+p.region,'allowing region forwarding');
    await command('region default '+p.region,line=>line==='Default scope is now '+p.region,'setting the default region');
  }
  if (p.ownerInfo) await save(command,'set owner.info '+p.ownerInfo,'saving the public owner note');
  if (p.location) {
    progress('Saving the public pin');
    const lat=coordinate(Number(p.latitude)),lon=coordinate(Number(p.longitude));
    const previousLat=await get(command,'lat'),previousLon=await get(command,'lon');
    const axis=(key:string,value:string)=>command(value==='<null>'?'unset '+key:'set '+key+' '+value,expectOk,
      'saving the public location',{key,value});
    if (lat!==previousLat && lon!==previousLon && previousLon!=='<null>') await axis('lon','<null>');
    if (lat!==previousLat) await axis('lat',lat);
    if (lon!==previousLon) await axis('lon',lon);
  }
  await save(command,'set wifi.telnet false','turning off remote Telnet');
  if (p.wifi) {
    progress('Configuring Wi-Fi');
    await save(command,'set wifi.ssid '+p.ssid,'saving the network name');
    await save(command,'set wifi.pass '+p.wifiPassword,'saving the Wi-Fi password');
  }
  progress('Restarting your repeater');
  await save(command,'reboot','restarting the repeater');
}

export function wifiError(ssid:string,password:string) {
  if (!serialText(ssid,1,32)) return 'Enter a Wi-Fi name up to 32 bytes without leading or trailing spaces.';
  if (!serialText(password,8,63)) return 'Enter a Wi-Fi password between 8 and 63 bytes without leading or trailing spaces.';
}

// Explicit correction after the rest of the profile was read back. A failed
// Wi-Fi check must never repeat the flash, admin or radio writes.
export async function correctWifi(command:Command,expected:Radio,ssid:string,password:string,writing:()=>void) {
  const error=wifiError(ssid,password);
  if (error) throw new SetupError(error);
  requireSetupBuild(await identify(command,expected));
  for (const slot of [1,2,3]) {
    if (await get(command,'mqtt.'+slot+'.host')) {
      throw new SetupError('Reporting settings changed. Review the connected services manually before changing Wi-Fi.');
    }
  }
  writing();
  await save(command,'unset wifi.ssid','clearing the network');
  await save(command,'set wifi.pass '+password,'saving the Wi-Fi password');
  await save(command,'set wifi.ssid '+ssid,'saving the corrected network name');
  await save(command,'reboot','restarting the repeater');
}

type ReportProgress = (message:string)=>void;

// The Heltec firmware waits 60s after a failed NTP request (10s timeout).
// Start a separate budget once the expected network has a usable address.
export async function networkReady(command:Command,ssid?:string,attempts=8,signal?:AbortSignal,
  progress?:ReportProgress,clockWaitMs=90_000) {
  let clockDeadline:number|undefined;
  let misses=0;
  while (true) {
    signal?.throwIfAborted();
    if (!await readWifiStatus(command,ssid)) {
      if (++misses>=attempts) throw new SetupError(
        'The repeater has no working Wi-Fi address yet. Check the network, then retry the connection check.','network');
      progress?.('Waiting for a Wi-Fi address');
      await wait(1500);
      continue;
    }
    misses=0;
    clockDeadline??=performance.now()+clockWaitMs;
    const time=await command('clock',line=>/^Clock: [0-9]+$/.test(line),'the repeater clock');
    const seconds=Number(time.slice(7));
    if (seconds>=1704067200 && Math.abs(Date.now()/1000-seconds)<60) return;
    const remaining=clockDeadline-performance.now();
    if (remaining<=0) throw new SetupError(
      'Wi-Fi is connected, but the clocks still disagree. Check your computer’s time and the network’s internet access, then try again. Leave the repeater powered on.');
    progress?.('Wi-Fi connected. Waiting for the repeater clock to sync. Checking automatically for up to '+Math.ceil(remaining/1000)+' more seconds.');
    await wait(Math.min(3000,remaining));
  }
}

export async function verifyProfile(command:Command,expected:Radio,p:ProfileCheck,signal?:AbortSignal,progress?:ReportProgress) {
  const radio=await identify(command,expected);
  const checks:Record<string,string>={
    name:p.name,radio:'869.618,62.500,8,8',tx:'14',dutycycle:'10',repeat:'on','radio.rxgain':String(!p.powerSaving),
    'wifi.telnet':'off','wifi.ssid':p.wifi?p.ssid:'','mqtt.1.host':'',
  };
  if (p.ownerInfo) checks['owner.info']=p.ownerInfo;
  if (p.location) Object.assign(checks,{lat:coordinate(Number(p.latitude)),lon:coordinate(Number(p.longitude))});
  for (const [key,value] of Object.entries(checks)) {
    if (await get(command,key)!==value) throw new SetupError('The saved '+(key==='lat'||key==='lon'?'location':'profile')+
      ' differs from your review. No settings were repeated. Check the repeater before continuing.','profile');
  }
  if (p.region) {
    const scope=await command('region default',line=>line.startsWith('Default scope is '),'reading the routing region');
    const allowed=await command('region list allowed',line=>/^[a-z0-9*,-]+$/i.test(line),'reading region forwarding');
    if (scope!=='Default scope is '+p.region || !allowed.split(',').includes(p.region)) {
      throw new SetupError('The routing region doesn’t match your review. Check the saved regions.','profile');
    }
  }
  if (p.wifi) await networkReady(command,p.ssid,8,signal,progress);
  return radio;
}

export async function verifySetup(port:SerialPort,expected:Radio,p:ProfileCheck,signal?:AbortSignal,progress?:ReportProgress) {
  return withConsole(port,async(command,peek)=>screen(await verifyProfile(command,expected,p,signal,progress),peek),8000,signal);
}

export async function proveWithRadio(port:SerialPort,expected:Radio,digest:string,signal?:AbortSignal,verifiedName?:string) {
  return withConsole(port,async (command,peek)=>{
    requireSetupBuild(await identify(command,expected));
    let signature:string;
    try { signature=await signChallenge(command,expected.key,digest); }
    catch { throw new SetupError('USB ownership signing failed. Reconnect the original board running the supported MCRS firmware.'); }
    // A missing display label shouldn't prevent an otherwise valid proof.
    const name=verifiedName ?? (await peek('get name',line=>line.startsWith('> ')))?.slice(2) ?? '';
    return {signature,setupName:serialText(name,1,31)?name:undefined};
  },8000,signal);
}

async function slotMatches(command:Command,iata:string,host:string) {
  for (const [field,value] of Object.entries({host,auth:'device',iata,'topic.root':packetTopic,username:'',password:'','auth.audience':''})) {
    if (await get(command,'mqtt.1.'+field)!==value) return false;
  }
  return true;
}

export async function verifyReporting(command:Command,expected:Radio,iata:string,signal?:AbortSignal,progress?:ReportProgress) {
  requireSetupBuild(await identify(command,expected));
  if (!await slotMatches(command,iata,signedUrl)) {
    throw new SetupError('Slot 1 doesn’t match the registration. No commands were repeated. Review the change to finish setup.','profile');
  }
  await networkReady(command,undefined,4,signal,progress);
}

export async function configureReporting(command:Command,expected:Radio,iata:string,activate:()=>Promise<void>,signal?:AbortSignal,
  writing:()=>void=()=>{},progress?:ReportProgress) {
  if (!requiredIata.test(iata)) throw new SetupError('Choose a reporting area.');
  requireSetupBuild(await identify(command,expected));
  await networkReady(command,undefined,4,signal,progress);
  await activate();
  await checkDevice(command,expected.key).catch(()=>{throw new SetupError('Reconnect the original repeater. No reporting settings were written.');});
  const set=(key:string,value:string)=>save(command,'set mqtt.1.'+key+' '+value,'configuring reporting in slot 1');
  writing();
  await set('host','""');
  await set('username','""');
  await set('password','""');
  await set('auth.audience','""');
  await set('auth','device');
  await set('iata',iata);
  await set('topic.root',packetTopic);
  if (!await slotMatches(command,iata,'')) {
    throw new SetupError('The reporting check failed. The endpoint has been left disabled. Recheck slot 1.');
  }
  await set('host',signedUrl);
  if (await get(command,'mqtt.1.host')!==signedUrl) throw new SetupError('Could not verify the reporting endpoint. Check slot 1.');
  await save(command,'mqtt restart','restarting reporting');
}
