import { useEffect, useState } from 'react';
import { Link } from 'react-router';
import * as enrollment from './enrollment.js';
import { Secret, Tick } from './Fields.js';
import { ExpiredRegistration, RegistrationDeadline, useRegistrationExpired } from './RegistrationDeadline.js';
import { publicSetup } from './radio.js';
import type { Wizard } from './useSetup.js';

export function Password({w}:{w:Wizard}) {
  const [message,note]=useState('');
  if (w.lost) return <>
    <p role="alert">The one-time delivery could not be confirmed. If the password was issued, there is no way to recover or replace it. Reflashing will not change ownership.</p>
    <p>If you already saved the details, <Link to="/login">sign in to the owner portal</Link> to finish setup.</p>
  </>;
  if (!w.password) return <>
    <p>Your ownership is verified. UK Mesh will issue your owner portal password <strong>once</strong>.</p>
    <p className="guided-warning">Have your password manager ready. If you lose the password, close this page or lose the delivery, nobody can recover or reset it.</p>
    {w.options?.temporary&&<p>DEV deletes this test account when its last one-hour registration expires.</p>}
    <p>This password is only for the owner portal. Your repeater signs in with its own device key.</p>
  </>;
  const {username,password}=w.password;
  async function copy() {
    try { await navigator.clipboard.writeText(password);note('Password copied. Save it in your password manager.'); }
    catch { note('Clipboard access was blocked. Use Show to copy the password manually or download the sign-in details.'); }
  }
  function download() {
    const blob=new Blob([(publicSetup?'UK Mesh':'UK Mesh DEV')+' owner portal\nUsername '+username+'\nPassword '+password+'\n'],{type:'text/plain;charset=utf-8'});
    const url=URL.createObjectURL(blob);
    const link=document.createElement('a');
    link.href=url;link.download=publicSetup?'ukmesh-owner.txt':'ukmesh-dev-owner.txt';
    link.click();
    setTimeout(()=>URL.revokeObjectURL(url),1000);
    note('The file contains your password in plain text. Store it somewhere private.');
  }
  return <>
    <p className="guided-warning">Save these details before continuing. There is no password reset or second copy.</p>
    <dl className="guided-review"><div><dt>Owner username</dt><dd><code>{username}</code></dd></div></dl>
    <Secret label="Owner password" value={password}/>
    <div className="mcrs-actions">
      <button className="site-btn site-btn--ghost" type="button" onClick={copy}>Copy password</button>
      <button className="site-btn site-btn--ghost" type="button" onClick={download}>Download sign-in details</button>
    </div>
    <p role="status" className="guided-help">{message||'Show reveals the password for 15 seconds. Download saves an unencrypted text file.'}</p>
    <p>After saving your password, select the repeater over USB to finish signed reporting in MQTT slot 1 for {w.profile.iata}.</p>
    <Tick checked={w.saved} set={w.save}>I have saved my username and password somewhere safe.</Tick>
  </>;
}

export function Proof({w}:{w:Wizard}) {
  return <>
    {w.proofOnly?<p>Link this repeater to <strong>{w.options?.owner}</strong> by signing a one-time challenge. This changes no firmware, settings or publishing permissions.</p>:
      <p>{w.newProfile?'Your settings have been verified. ':''}Select the same USB port to prove control of this repeater. The private key stays on the board.</p>}
    <dl className="guided-review">
      <div><dt>Board</dt><dd>{w.radio?.board.name}</dd></div>
      <div><dt>Firmware</dt><dd>MCRS {w.radio?.build}</dd></div>
      <div><dt>Account</dt><dd>{w.challenge?.username||w.options?.owner||w.handle||'Generate an owner username'}</dd></div>
      {!w.proofOnly&&<div><dt>Area</dt><dd>{w.profile.iata}</dd></div>}
    </dl>
    {w.options?.temporary&&<p className="guided-warning">New DEV registrations last one hour from USB proof. Reflashing or renaming a repeater with the same public key won’t restart the timer.</p>}
    {!w.proofOnly&&!w.guest&&<p>Once ownership is confirmed, setup will connect this repeater to UK Mesh using signed reporting in MQTT slot 1.</p>}
    {w.guest&&<p>Next you’ll receive a one-time portal password. It cannot be recovered or replaced.</p>}
    {!w.canEnroll&&w.options&&<p role="alert">Check your owner session and registration availability before continuing.</p>}
  </>;
}

export function Report({w}:{w:Wizard}) {
  return <>
    <p>Registered to <strong>{w.challenge?.username}</strong>. UK Mesh will check the device signature each time it connects.</p>
    <p>If you need to stop, sign in to the owner portal and register this existing repeater again to finish setup. No reflash is needed.</p>
    <p className="guided-warning">This replaces the current broker, username and password in MQTT slot 1. It leaves the other slots untouched. The repeater must have Wi-Fi and a synchronised clock.</p>
  </>;
}

export function Waiting({id,migrating}:{id:string;migrating:boolean}) {
  const [result,show]=useState<enrollment.Reporting>();
  const [failed,fail]=useState(false);
  const expired=useRegistrationExpired(result?.expiresAt);
  useEffect(()=>{
    if (expired) return;
    const controller=new AbortController();
    let timer:ReturnType<typeof setTimeout>;
    async function poll() {
      if (controller.signal.aborted) return;
      let stop=false;
      if (!document.hidden) {
        try {
          const status=await enrollment.reporting(id,controller.signal);
          if (controller.signal.aborted) return;
          show(status);fail(false);
        } catch (err) {
          if (controller.signal.aborted) return;
          fail(true);
          stop=err instanceof enrollment.EnrollmentError && [401,403,404,410].includes(err.code);
        }
      }
      if (!stop) timer=setTimeout(poll,4000);
    }
    void poll();
    return ()=>{controller.abort();clearTimeout(timer);};
  },[id,expired]);
  if (expired) return <ExpiredRegistration/>;
  const message=failed?'Live checks are unavailable. Sign in to the owner portal to check this repeater.':
    !result?'Checking the UK Mesh session…':!result.authenticated?'Waiting for the repeater to sign in…':
    !result.connected?'The repeater is offline. Check Wi-Fi and power.':!result.received?'Connected, waiting for the first received packet':
    migrating?'A private test reception arrived. An operator must complete the cutover.':
    result.expiresAt?'UK Mesh received a packet. Your DEV reports stay private.':
    result.state==='trusted'?'UK Mesh is receiving packets from this verified repeater.':'UK Mesh received a packet. Private verification has started.';
  return <>
    <p className="guided-status" role="status">{message}</p>
    {result?.expiresAt&&<p>DEV deletes this observer and its reports on <RegistrationDeadline at={result.expiresAt}/>.</p>}
    <ul className="guided-milestones">
      {([
        ['Ownership verified',true],['Device authenticated',result?.authenticated],['Currently connected',result?.connected],
        ['Fresh status received',result?.status],['First received packet',result?.received],
      ] as const).map(([label,done],index)=><li key={label} data-ok={Boolean(done&&(!failed||!index))}>
        <span>{label}</span><strong>{failed&&index?'Unknown':done?'Yes':index===2&&result?'Offline':'Waiting'}</strong>
      </li>)}
    </ul>
    <p>{!result?.received&&'It can take time to hear nearby radio traffic. '}You can disconnect USB and follow progress later in the <Link to="/login">owner portal</Link>.</p>
  </>;
}
