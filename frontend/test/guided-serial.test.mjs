import assert from 'node:assert/strict';
import test from 'node:test';
import { boards } from '../src/features/mcrs/release.mjs';
import { withConsole, validText } from '../src/features/mcrs/guided/console.mjs';
import { displayRows,readDisplay } from '../src/features/mcrs/guided/hardware/oled.mjs';
import { identify,networkReady,requireSetupBuild,setupBuild,emptyProfile,writeProfile,verifyProfile,
  correctWifi,configureReporting,coordinate,validateProfile } from '../src/features/mcrs/guided/radio.ts';

const key='A0'.repeat(32);
const radio={board:boards[0],build:setupBuild,key};
const profile={...emptyProfile,name:'Test field radio',ssid:'Example network',wifiPassword:'Example wifi password',
  adminPassword:'Example pass',confirmPassword:'Example pass',iata:'GLA'};
const version='MCRS '+setupBuild;
function mock(respond) {
  let stream;
  const commands=[];
  return {commands,async open({baudRate}){
    assert.equal(baudRate,115200);
    this.readable=new ReadableStream({start(c){stream=c}});
    this.writable=new WritableStream({write(bytes){
      const text=new TextDecoder().decode(bytes);assert.ok(text.endsWith('\r'));
      const cmd=text.slice(0,-1);commands.push(cmd);
      const reply=respond(cmd,commands);
      const data=typeof reply==='string'?new TextEncoder().encode(reply):reply;
      for(let i=0;i<data.length;i+=3)stream.enqueue(data.slice(i,i+3));
    }});
  },async close(){this.closed=!this.readable.locked&&!this.writable.locked}};
}
const echo=(cmd,line)=>cmd+'\r\n'+line+'\r\n';

test('Fragmented defmt, boot noise and incomplete version echo leave exact board and full-key checks intact',async()=>{
  for(const board of boards){
    const bytes=Buffer.from([255,0,0,13,10,1,0]);
    const port=mock(cmd=>cmd==='version'?'Boot\r\nersion\r\n'+version+'\r\n':
      cmd==='board'?Buffer.concat([Buffer.from('boar'),bytes,Buffer.from('d\r\n'+board.model+'\r\n')]):
      Buffer.concat([Buffer.from(cmd+'\r\n> '+key.slice(0,11)),bytes,Buffer.from(key.slice(11).toLowerCase()+'\r\n')]));
    assert.deepEqual(await withConsole(port,send=>identify(send),100),{...radio,board});
    assert.equal(port.closed,true);
    await assert.rejects(withConsole(port,send=>identify(send,{...radio,board,key:key.slice(0,-2)+'B1'}),100),/different identity/);
    assert.equal(port.closed,true);
    if(board!==radio.board)assert.throws(()=>requireSetupBuild({...radio,board},radio.board),/printed model/);
  }
  assert.throws(()=>requireSetupBuild({...radio,build:'0.3.2+11223344'}),/qualified/);
});
test('Only a read-only version probe retries. Timeouts, USB interruption, stale replies and errors never include a secret',async()=>{
  const port=mock((cmd,history)=>cmd==='version'?(history.length===1?'boot\r\n':version+'\r\n'):'OK\r\n');
  await assert.rejects(withConsole(port,async send=>{
    await send('version',line=>line===version,'version');
    await send('set password sensitive',line=>line==='OK','the admin password');
  },1350),error=>/No reply/.test(error.message)&&!error.message.includes('sensitive'));
  assert.deepEqual(port.commands,['version','version','set password sensitive']);
  for(const [line,error] of [['waiting for download','download mode'],['','sent no data'],['sensitive\n','no MCRS version']]){
    const p=mock(()=>line);
    await assert.rejects(withConsole(p,send=>identify(send),25),e=>e.message.includes(error)&&!e.message.includes('sensitive'));
    assert.ok(p.closed);
  }
  const rejected=mock(cmd=>echo(cmd,'Error: sensitive'));
  await assert.rejects(withConsole(rejected,send=>send('set password sensitive',()=>false,'the setting'),40),
    e=>e.message.includes('rejected')&&!e.message.includes('sensitive'));
  assert.ok(rejected.closed);
  await assert.rejects(withConsole({async open(){throw Error('sensitive')}},()=>{}),/Cannot open/);
  const p=mock(()=>''),abort=new AbortController();
  setTimeout(()=>abort.abort(),20);
  await assert.rejects(withConsole(p,send=>identify(send),2500,abort.signal));
  assert.ok(p.closed);
});
test('Lost acknowledgement uses a new exact getter only for safe fields. Dropped reads cannot borrow unverified replies',async()=>{
  for(const [key,value] of [['lat','55.123456'],['lon','-2.000000'],['radio.rxgain','false']]){
    const p=mock(cmd=>cmd.startsWith('set')?'OK\r\n':echo(cmd,'> '+value));
    const request='set '+key+' '+value;
    await withConsole(p,send=>send(request,line=>line==='OK','saving setting',{key,value}),2400);
    assert.deepEqual(p.commands,[request,'get '+key]);assert.ok(p.closed);
  }
  const stale=mock((cmd,history)=>history.length===1?'> old\r\n':echo(cmd,'> current'));
  assert.equal(await withConsole(stale,send=>send('get name',s=>s.startsWith('> '),'name'),2300),'> current');
  const secret=mock(()=>{throw Error()});
  await assert.rejects(withConsole(secret,send=>send('set wifi.pass secret',()=>true,'password',{key:'wifi.pass',value:'secret'})),/Invalid USB command/);
  assert.equal(secret.commands.length,0);
});
test('OLED draws observed counters and battery only and ignores a missing optional read',async()=>{
  const port=mock(cmd=>echo(cmd,cmd==='get name'?' > inappropriate\r\n> Hill':
    'Packets received: 3\r\nPackets sent: 2\r\nPacket errors: 1\r\nBattery: 3900mV'));
  const display=await withConsole(port,(_,peek)=>readDisplay(peek,key),90);
  assert.deepEqual(display,{name:'Hill',prefix:'a0a0a0',packets:'RX:3 TX:2 E:1',battery:'Battery: 3.900V 75%'});
  assert.match(displayRows({...display,name:'<script>'},version),/^[M0-9h.vZ -]+$/);
  const absent=mock(cmd=>cmd==='status'?'':echo(cmd,'> '+key));
  await withConsole(absent,async(send,peek)=>{
    const view=await readDisplay(peek,key,'Hill');
    assert.equal(view.packets,'');assert.equal(view.battery,'');
    assert.equal(await send('get public.key',s=>s.startsWith('> '),'identity'),'> '+key);
  },100);
});

function consoleDevice(initial={}) {
  const commands=[],values={'mqtt.1.host':'','radio.rxgain':'true',lat:'<null>',lon:'<null>',...initial};
  const command=async(cmd,matches)=>{
    commands.push(cmd);
    let reply='OK';
    if(cmd==='version')reply=version;
    else if(cmd==='board')reply=radio.board.model;
    else if(cmd==='get public.key')reply='> '+key;
    else if(cmd.startsWith('get '))reply='> '+(values[cmd.slice(4)]??'');
    else if(cmd==='wifi status'){
      matches('Connected to '+values['wifi.ssid']);reply=values.ip??'IP: 192.0.2.123, Signal: -42 dBm';
    } else if(cmd==='clock')reply='Clock: '+(values.time??Math.floor(Date.now()/1000));
    else if(cmd.startsWith('set ')){
      const [,name,value]=/^set ([^ ]+) (.+)$/.exec(cmd);
      values[name]=value==='""'?'':name==='radio'?'869.618,62.500,8,8':name==='wifi.telnet'?'off':value;
    } else if(cmd.startsWith('unset '))values[cmd.slice(6)]=/unset (lat|lon)$/.test(cmd)?'<null>':'';
    else if(cmd.startsWith('region default ')){
      values.region=cmd.slice(15);reply='Default scope is now '+values.region;
    } else if(cmd==='region default')reply='Default scope is '+values.region;
    else if(cmd==='region list allowed')reply='other,'+values.region;
    assert.ok(matches(reply),'fixture reply did not satisfy command');
    return reply;
  };
  return {command,commands,values};
}
test('Profile validation, six decimal location, existing position preservation and UK radio defaults',async()=>{
  for(const text of ['\ncommand','\r','\u2028','\0','\u0001','\ud800','\u009f',' leading','trailing ','é'.repeat(17)])assert.equal(validText(text,1,32),false);
  assert.equal(coordinate(-0.00000001),'0.000000');
  for(const [lat,lon] of [['','3'],['4',''],['91','0'],['0','-181'],['1.1234567','0'],['1e2','0'],['.','0'],['1,2','0']]){
    assert.ok(validateProfile({...profile,location:true,latitude:lat,longitude:lon}));
  }
  for(const location of [true,false]){
    const p={...profile,location,latitude:location?'55.1':'',longitude:location?'-3.200001':'',region:'central',ownerInfo:'Public note'};
    const d=consoleDevice({lat:'52.000000',lon:'-1.000000'});
    await writeProfile(d.command,radio,p,()=>{});
    await verifyProfile(d.command,radio,p);
    assert.equal(d.values.lat,location?'55.100000':'52.000000');
    assert.equal(d.values.lon,location?'-3.200001':'-1.000000');
    if(location){
      assert.ok(d.commands.indexOf('unset lon')<d.commands.indexOf('set lat 55.100000'));
      d.values.lon='-3.200000';
      await assert.rejects(verifyProfile(d.command,radio,p),err=>err.recovery==='profile'&&!err.message.includes('-3.2'));
    }else assert.ok(!d.commands.some(cmd=>/ (lat|lon)\b/.test(cmd)));
    for(const setting of ['set tx 14','set dutycycle 10','set radio 869.618,62.5,8,8','set wifi.telnet false',
      'set repeat on','region allowf central','set owner.info Public note'])assert.ok(d.commands.includes(setting));
  }
});
test('Wi-Fi readiness checks SSID, usable IP and clock before grant activation. A correction does not repeat profile writes',async()=>{
  for(const extra of [{ip:'IP: 0.0.0.0, Signal: 2'},{ip:'IP: 999.2.3.4, Signal: 4'},{time:0},{'wifi.ssid':'Other'}]){
    const d=consoleDevice({'wifi.ssid':profile.ssid,...extra});
    await assert.rejects(networkReady(d.command,profile.ssid,1,undefined,undefined,0),
      err=>extra.time===0 ? !err.recovery && /Wi-Fi is connected/.test(err.message) : err.recovery==='network');
    assert.equal(d.commands.some(c=>c.startsWith('set ')),false);
  }
  for(const slot of [2,3]){
    const d=consoleDevice({['mqtt.'+slot+'.host']:'other.example'});
    await assert.rejects(writeProfile(d.command,radio,profile,()=>{}),/slot 2 or 3/);
    await assert.rejects(correctWifi(d.command,radio,profile.ssid,profile.wifiPassword,()=>{}),/manually/);
    assert.ok(!d.commands.some(c=>/^(set|unset) /.test(c)));
  }
  const d=consoleDevice();
  await correctWifi(d.command,radio,profile.ssid,profile.wifiPassword,()=>{});
  assert.deepEqual(d.commands.filter(c=>/^(set|unset) |^reboot/.test(c)),
    ['unset wifi.ssid','set wifi.pass '+profile.wifiPassword,'set wifi.ssid '+profile.ssid,'reboot']);
});
test('Signed slot 1 clears previous credentials and audience, confirms settings, then writes the host last',async()=>{
  const d=consoleDevice({'wifi.ssid':profile.ssid,'mqtt.1.password':'old','mqtt.1.auth.audience':'old','mqtt.2.host':'unchanged'});
  let activated=0;
  await configureReporting(d.command,radio,'GLA',async()=>{activated=d.commands.length});
  assert.ok(activated>0&&activated<d.commands.indexOf('set mqtt.1.host ""'));
  assert.deepEqual(d.commands.filter(c=>c.startsWith('set ')),[
    'set mqtt.1.host ""','set mqtt.1.username ""','set mqtt.1.password ""','set mqtt.1.auth.audience ""',
    'set mqtt.1.auth device','set mqtt.1.iata GLA','set mqtt.1.topic.root meshcore-test/{IATA}/{PUBLIC_KEY}/packets',
    'set mqtt.1.host wss://dev.ukmesh.com/mqtt-device']);
  assert.equal(d.values['mqtt.2.host'],'unchanged');assert.equal(d.commands.at(-1),'mqtt restart');
  const denied=consoleDevice({'wifi.ssid':'Example network'});
  await assert.rejects(configureReporting(denied.command,radio,'GLA',async()=>{throw Error('denied')}),/denied/);
  assert.ok(!denied.commands.some(cmd=>/^(set |unset |mqtt )/.test(cmd)));
});

test('Boot-time getter rejection and missing clock echo retry only the read',async()=>{
  const port=mock((cmd,history)=>{
    const first=history.filter(c=>c===cmd).length===1;
    if(cmd==='get name')return echo(cmd,first?'Error: busy\r\n> stale':'> Hill');
    if(cmd==='clock')return first?'Clock: 1\r\n':echo(cmd,'Clock: 2');
    return '';
  });
  await withConsole(port,async send=>{
    assert.equal(await send('get name',s=>s.startsWith('> '),'name'),'> Hill');
    assert.equal(await send('clock',s=>s.startsWith('Clock: '),'clock'),'Clock: 2');
  },3000);
  assert.deepEqual(port.commands,['get name','get name','clock','clock']);
  const rejected=mock(cmd=>echo(cmd,'Error: private data'));
  await assert.rejects(withConsole(rejected,send=>send('get name',()=>false,'name')),
    err=>/Could not read name/.test(err.message)&&!err.message.includes('private data'));
  assert.equal(rejected.commands.length,2);
});
test('A delayed clock can sync on the next firmware retry without changing Wi-Fi',async t=>{
  t.mock.timers.enable({apis:['setTimeout']});
  let elapsed=0;
  t.mock.method(performance,'now',()=>elapsed);
  const d=consoleDevice({'wifi.ssid':profile.ssid,time:0});
  const progress=[];
  const pending=networkReady(d.command,profile.ssid,8,undefined,message=>progress.push(message));
  for(let i=0;i<24;i++){
    await new Promise(resolve=>setImmediate(resolve));
    if(i===23)d.values.time=Math.floor(Date.now()/1000);
    elapsed+=3000;
    t.mock.timers.tick(3000);
  }
  await pending;
  assert.match(progress[0],/Wi-Fi connected/);
  assert.ok(d.commands.every(cmd=>cmd==='wifi status'||cmd==='clock'));
});
