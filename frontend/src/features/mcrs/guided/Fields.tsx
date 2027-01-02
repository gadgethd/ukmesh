import { useEffect, useId, useState, type ReactNode } from 'react';
import { Link } from 'react-router';
import { boards } from '../firmware.js';
import type { Wizard } from './useSetup.js';

export function Tick({checked,set,children}:{checked:boolean;set:(on:boolean)=>void;children:ReactNode}) {
  return <label className="guided-tick">
    <input type="checkbox" checked={checked} onChange={event=>set(event.target.checked)}/>
    <span>{children}</span>
  </label>;
}

export function Secret({label,value,onChange}:{label:string;value:string;onChange?:(text:string)=>void}) {
  const id=useId();
  const [visible,reveal]=useState(false);
  useEffect(()=>{
    if (!visible) return;
    const clear=()=>reveal(false);
    const timer=setTimeout(clear,15000);
    window.addEventListener('blur',clear);
    return ()=>{ clearTimeout(timer);window.removeEventListener('blur',clear); };
  },[visible]);
  return <div className="guided-secret">
    <label htmlFor={id}>{label}</label>
    <div>
      <input id={id} autoComplete="new-password" autoCapitalize="none" spellCheck={false}
        type={visible?'text':'password'} readOnly={!onChange} value={!onChange&&!visible?'••••••••••••':value}
        onChange={e=>onChange?.(e.target.value)}/>
      <button type="button" aria-controls={id} aria-label={(visible?'Hide ':'Show ')+label.toLowerCase()}
        aria-pressed={visible} onClick={()=>reveal(v=>!v)}>{visible?'Hide':'Show'}</button>
    </div>
  </div>;
}

export function BoardChoice({w}:{w:Wizard}) {
  return <>
    <p>Match the model printed on your Heltec board. You can also select a board in the illustration.</p>
    <fieldset className="guided-boards"><legend>Board model</legend>
      {boards.map(board=><label key={board.id}>
        <input type="radio" name="heltec" checked={board===w.board} onChange={()=>w.choose(board)}/>
        <span>{board.name}<small>{board.id==='heltec-wsl3'?'No display · Side buttons':'OLED display · Front buttons'}</small></span>
        <code>{board.flashSize.replace('MB',' MB')}</code>
      </label>)}
    </fieldset>
  </>;
}

export function Details({w}:{w:Wizard}) {
  const p=w.profile;
  return <>
    <label>Repeater name<input value={p.name} maxLength={31} autoComplete="off"
      onChange={e=>w.change({name:e.target.value})} placeholder="Choose a public name"/></label>
    <div className="guided-pair">
      <Secret label="Admin password" value={p.adminPassword} onChange={adminPassword=>w.change({adminPassword})}/>
      <Secret label="Confirm admin password" value={p.confirmPassword} onChange={confirmPassword=>w.change({confirmPassword})}/>
    </div>
    <p className="guided-help">Use 8–64 bytes. This protects remote administration of the repeater. Keep it separate from your Wi-Fi and owner passwords.</p>
    <Tick checked={p.powerSaving} set={powerSaving=>w.change({powerSaving})}>
      Power saving <small>Turn off receiver boost to reduce power use.</small>
    </Tick>
    <details>
      <summary>Routing region and public owner note</summary>
      <label>MeshCore routing region (optional)<input value={p.region} maxLength={30} autoComplete="off"
        onChange={e=>w.change({region:e.target.value})}/></label>
      <p className="guided-help">Use the scope agreed by your local mesh. This enables forwarding and sets your default advert scope.</p>
      <label>Public owner note (optional)<input value={p.ownerInfo} maxLength={119} autoComplete="off"
        onChange={e=>w.change({ownerInfo:e.target.value})}/></label>
    </details>
  </>;
}

export function Wifi({w}:{w:Wizard}) {
  return <>
    <p>Wi-Fi lets a home repeater report to UK Mesh. It can still relay radio packets offline.</p>
    <Tick checked={w.profile.wifi} set={wifi=>w.change({wifi,...(!wifi?{ssid:'',wifiPassword:''}:{})})}>
      Connect to Wi-Fi
    </Tick>
    {w.profile.wifi?<><label>Wi-Fi network name<input autoComplete="off" autoCapitalize="none" spellCheck={false}
      value={w.profile.ssid} maxLength={32} onChange={e=>w.change({ssid:e.target.value})}/></label>
      <Secret label="Wi-Fi password" value={w.profile.wifiPassword} onChange={wifiPassword=>w.change({wifiPassword})}/>
      <p className="guided-help">Use a 2.4 GHz WPA network with internet access. Passwords must be 8–63 bytes.</p>
    </>:<p>Reporting is off. Applying this profile will clear the saved Wi-Fi network and reporting slot 1.</p>}
  </>;
}

export function LocationFields({w}:{w:Wizard}) {
  const p=w.profile;
  return <>
    <p>Help nearby mesh users find your repeater. If you leave location off, any saved location will stay unchanged.</p>
    <Tick checked={p.location} set={location=>w.change({location,latitude:'',longitude:''})}>Share a public location</Tick>
    {p.location&&<>
      <p>Select a point on the map, drag the pin or enter decimal coordinates with up to six decimal places.</p>
      <div className="guided-pair">
        <label>Latitude<input inputMode="decimal" autoComplete="off" value={p.latitude}
          onChange={e=>w.change({latitude:e.target.value})}/></label>
        <label>Longitude<input inputMode="decimal" autoComplete="off" value={p.longitude}
          onChange={e=>w.change({longitude:e.target.value})}/></label>
      </div>
      <button className="site-btn site-btn--ghost" type="button" onClick={()=>w.change({latitude:'',longitude:''})}>Clear pin</button>
    </>}
  </>;
}

function OwnerUsername({w}:{w:Wizard}) {
  const id=useId();
  const state=w.availability;
  const invalid=state==='taken'||state==='invalid';
  return <div className="guided-username" data-state={state}>
    <label htmlFor={id}>Owner username (optional)</label>
    <input id={id} value={w.handle} onChange={e=>w.name(e.target.value)} autoComplete="off"
      autoCapitalize="none" spellCheck={false} maxLength={24} placeholder="Generate a username for me"
      aria-invalid={invalid} aria-describedby={id+'-status '+id+'-hint'}/>
    <div id={id+'-status'} role="status" aria-atomic="true" className="guided-availability">
      {state!=='skip'&&<>
        <svg viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth="1.8"
          strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
          {state==='checking'?<path d="M10 2a8 8 0 1 1-8 8"/>:<>
            <circle cx="10" cy="10" r="8"/>
            <path d={state==='available'?'M6 10l3 3 5-6':'M10 6v5m0 3v.1'}/>
          </>}
        </svg>
        <span>
          {state==='checking'&&'Checking username…'}
          {state==='available'&&'Username available. It will be reserved when you prove ownership.'}
          {state==='taken'&&<>That username is unavailable. Choose another or <Link to="/login">sign in</Link>.</>}
          {state==='invalid'&&'Start with a lowercase letter. Use only lowercase letters, digits or hyphens.'}
          {state==='failed'&&<>Couldn’t check this username. <button type="button" className="site-btn site-btn--ghost" onClick={w.retryHandle}>Try again</button></>}
        </span>
      </>}
    </div>
    <p id={id+'-hint'} className="guided-help">
      {state==='skip'?'Leave blank for a generated username, or start with a lowercase letter and use up to 24 lowercase letters, digits or hyphens. ':''}
      Your password is issued once and cannot be replaced.
    </p>
  </div>;
}

export function AccountChoice({w}:{w:Wizard}) {
  return <>
    {w.newProfile&&<Tick checked={w.reporting} set={w.share}>
      Report to UK Mesh <small>Recommended for a home repeater with Wi-Fi.</small>
    </Tick>}
    {w.reporting?<>{!w.options?<p role="status">Checking your owner session…</p>:!w.canEnroll?
      <><p role="status">Signed registration is unavailable for this session. You can use <Link to="/flash?mode=manual">manual setup</Link>{w.newProfile?' or continue without reporting':''}.</p>
      <button type="button" className="site-btn site-btn--ghost" onClick={w.recheck}>Check again</button></>:
      <>
        <p>UK Mesh requires signed reporting. Setup replaces the broker and credentials in MQTT slot 1 after ownership is confirmed. Other MQTT slots stay unchanged.</p>
        {w.options.temporary&&<p className="guided-warning">Reporting stays private. DEV removes each new observer after one hour, even if it stays online.</p>}
        {w.options.owner?<p>Link this device to <strong>{w.options.owner}</strong>. Your sign-in stays the same.</p>:<>
          <p>Already have an account? <Link to="/login">Sign in to your owner portal</Link> before registering an existing repeater.</p>
          <OwnerUsername w={w}/>
        </>}
        <label>Reporting area (IATA)
          <select value={w.profile.iata} onChange={e=>w.change({iata:e.target.value})}>
            <option value="">Choose the nearest area</option>
            {w.options.regions.map(code=><option value={code} key={code}>{code} · {airports[code]??code}</option>)}
          </select>
        </label>
        <p className="guided-help">This area groups UK Mesh reports. It doesn’t change your MeshCore routing region.</p>
        {w.journey==='migrate'&&<p className="guided-warning">DEV migration rehearsal. Save your current slot 1 settings first. The signed connection will be tested privately until an operator completes the cutover.</p>}
      </>}
    </>:<p>No account will be created and this repeater won’t report to UK Mesh.</p>}
  </>;
}

const airports:Record<string,string>={
  ABZ:'Aberdeen',BFS:'Belfast International',BHD:'Belfast City',BHX:'Birmingham',BLK:'Blackpool',BOH:'Bournemouth',
  BRS:'Bristol',BZZ:'Brize Norton',CAX:'Carlisle',CBG:'Cambridge',CEG:'Hawarden',CWL:'Cardiff',DND:'Dundee',
  DSA:'Doncaster Sheffield',EDI:'Edinburgh',EMA:'East Midlands',EXT:'Exeter',FAB:'Farnborough',GLA:'Glasgow',
  GLO:'Gloucestershire',HUY:'Humberside',INV:'Inverness',IOM:'Isle of Man',JER:'Jersey',KOI:'Kirkwall',
  LBA:'Leeds Bradford',LCY:'London City',LDY:'City of Derry',LGW:'London Gatwick',LHR:'London Heathrow',
  LPL:'Liverpool',LTN:'London Luton',MAN:'Manchester',MME:'Teesside',NCL:'Newcastle',NQY:'Newquay',NWI:'Norwich',
  PIK:'Glasgow Prestwick',SEN:'Southend',SOU:'Southampton',STN:'London Stansted',SYY:'Stornoway',WIC:'Wick',YEO:'Yeovilton',
};

export function Review({w}:{w:Wizard}) {
  const p=w.profile;
  return <>
    <dl className="guided-review">
      <div><dt>Board</dt><dd>{w.radio?.board.name}</dd></div>
      <div><dt>Repeater</dt><dd>{p.name} · {p.powerSaving?'Power saving':'Receiver boost'}</dd></div>
      <div><dt>Radio</dt><dd>EU/UK Narrow · 869.618 MHz · 14 dBm · 10% duty cycle</dd></div>
      <div><dt>Routing region</dt><dd>{p.region||'Unchanged'}</dd></div>
      {p.ownerInfo&&<div><dt>Public owner note</dt><dd>{p.ownerInfo}</dd></div>}
      <div><dt>Wi-Fi</dt><dd>{p.wifi?p.ssid:'Off'}</dd></div>
      <div><dt>Public location</dt><dd>{p.location?p.latitude+', '+p.longitude:'Unchanged'}</dd></div>
      <div><dt>UK Mesh</dt><dd>{w.reporting?p.iata+' · '+(w.options?.owner||w.handle||'Generated username'):'Reporting off'}</dd></div>
    </dl>
    <div className="guided-pair">
      <Secret label="Admin password" value={p.adminPassword}/>
      {p.wifi&&<Secret label="Wi-Fi password" value={p.wifiPassword}/>}
    </div>
    <p className="guided-warning">Applying this profile clears the previous Wi-Fi network and MQTT slot 1. Select the same USB device again to write these settings and reboot.</p>
  </>;
}
