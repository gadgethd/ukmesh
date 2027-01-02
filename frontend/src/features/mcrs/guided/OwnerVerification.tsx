import { useState } from 'react';
import { Link } from 'react-router';
import { useVisibilityPoll } from '../../../hooks/useVisibilityPoll.js';
import { verification, type Verification } from './enrollment.js';
import { ExpiredRegistration, RegistrationDeadline, useRegistrationExpired } from './RegistrationDeadline.js';
import './verification.css';

const clock = new Intl.DateTimeFormat('en-GB', {
  day:'numeric', month:'short', year:'numeric', hour:'2-digit', minute:'2-digit', timeZone:'UTC',
});
function when(value:string|null, missing='Waiting') {
  if (!value) return missing;
  return <time dateTime={value}>{clock.format(new Date(value))} UTC</time>;
}

function describe(v:Verification) {
  if (v.state==='revoked') return ['Access revoked','Signed reporting is disabled. Contact a UK Mesh operator before reconnecting.'];
  if (v.state==='quarantined') return ['Reporting paused','Reports are isolated while a UK Mesh operator investigates.'];
  if (v.expiresAt) return ['One-hour DEV test','Reports stay private. This test ends without automatic verification. DEV then deletes the observer and its reports.'];
  if (v.migration==='testing') return ['Private connection test','An operator will confirm the switch from password-based publishing. Test packets stay private.'];
  if (v.migration==='barrier') return ['Switch in progress','Publishing is paused until the operator confirms the previous connection has closed.'];
  if (v.state==='trusted') return ['Verified','New reports can contribute to public maps and statistics. Earlier private reports stay private.'];
  if (v.state==='review') return ['In review','Your reports remain private. An operator will review them while daily checks continue. A quiet area can take longer.'];
  if (v.state==='probation') return v.extended
    ? ['Verification extended','The last check couldn’t confirm enough activity. Reports stay private while we check again each day. You can leave your repeater running.']
    : ['Verification in progress','Your reports stay private while UK Mesh compares what nearby repeaters hear. The first check is 24 hours after your first received packet.'];
  if (!v.activatedAt) return ['Registered','You’ve proved ownership. To start reporting, connect this repeater by USB and finish setup with this account.'];
  if (!v.authenticatedAt) return ['Waiting for sign-in','UK Mesh hasn’t seen a signed connection yet. Check power, Wi-Fi and the repeater clock. You can resume setup over USB.'];
  return ['Waiting for a reception',v.connected?'Connected, waiting for the first received packet. A status update alone doesn’t start verification.':
    'Verification starts when the repeater reconnects and receives a live radio packet.'];
}

export default function OwnerVerification({identity,multiple}:{identity:string;multiple:boolean}) {
  const [data,setData]=useState<Verification>();
  const [failed,setFailed]=useState(false);
  const expired=useRegistrationExpired(data?.expiresAt);
  const refresh=useVisibilityPoll(async signal=>{
    const result=await verification(identity,signal);
    if (!signal.aborted) {setData(result);setFailed(false);}
  },{enabled:!expired,scopeKey:identity,intervalMs:15_000,timeoutMs:18_000,onError:()=>setFailed(true)});
  if (expired) return <ExpiredRegistration/>;
  if (failed) return <p className="prose-note" role="status">Couldn’t confirm verification or connection status.{' '}
    <button className="site-btn site-btn--ghost" onClick={refresh}>Retry</button></p>;
  if (!data) return <p className="prose-note" role="status">Checking verification…</p>;
  const [title,description]=describe(data);
  const checking=['probation','review'].includes(data.state);
  const connected=data.connected;
  const blocked=['revoked','quarantined'].includes(data.state);
  const elapsed=data.nextCheck ? Math.min(1440,Math.max(0,1440+Math.floor((Date.now()-Date.parse(data.nextCheck))/60_000))) : 0;
  return <section className="observer-check" aria-label="Observer verification">
    <header>
      <div>
        <span>Observer verification{data.iata?' · '+data.iata:''}{multiple?' · '+identity.slice(0,10)+'…':''}</span>
        <h3>{title}</h3>
      </div>
      <strong data-online={connected}>{connected?'Connected':blocked?'Blocked':data.activatedAt?'Offline':'Not connected'}</strong>
    </header>
    <p>{description}</p>
    {data.expiresAt&&<p><strong>Expires <RegistrationDeadline at={data.expiresAt}/></strong></p>}
    {checking&&!data.expiresAt&&data.nextCheck&&<div className="observer-time">
      <div><strong>{Math.floor(elapsed/60)}h {elapsed%60}m of 24h elapsed</strong>
        <span>{elapsed===1440?'Assessment pending':'Next check '}{elapsed!==1440&&when(data.nextCheck)}</span></div>
      <progress aria-label="Minutes elapsed in this verification window" value={elapsed} max={1440}/>
      <span>This measures time only. Verification may take several checks.</span>
    </div>}
    <dl>
      <div><dt>Last accepted packet</dt><dd>{when(data.lastRxAt)}</dd></div>
      <div><dt>{data.trustedAt?'Verified on':'First reception'}</dt><dd>{when(data.trustedAt||data.firstRxAt)}</dd></div>
      {checking?<div><dt>{data.expiresAt?'Distinct receptions this hour':'Distinct receptions · 7 days'}</dt><dd>{data.distinctReceptions.toLocaleString('en-GB')}</dd></div>:
        <div><dt>Registered</dt><dd>{when(data.registeredAt)}</dd></div>}
    </dl>
    <details className="observer-connection">
      <summary>Connection details</summary>
      <dl>
        <div><dt>Authentication</dt><dd>{!data.activatedAt?'USB proof only':'Device signature'}</dd></div>
        <div><dt>Last sign-in</dt><dd>{when(data.authenticatedAt)}</dd></div>
        <div><dt>Last status</dt><dd>{when(data.lastStatusAt)}</dd></div>
      </dl>
    </details>
    {!data.expiresAt&&!connected&&!blocked&&data.authenticatedAt&&<p>Check the power and Wi-Fi connection. A period offline won’t cancel your registration.</p>}
    {data.state==='registered'&&!data.migration&&!connected&&
      <Link className="site-btn site-btn--ghost" to="/flash?mode=register">Resume reporting setup</Link>}
  </section>;
}
