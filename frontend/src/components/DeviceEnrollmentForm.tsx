import { observerSerial, signWithObserver } from './observerSerial.js';
import { useEffect, useState } from 'react';
import { Link } from 'react-router';
import { getCurrentSite } from '../config/site.js';

type Step = 'loading' | 'start' | 'challenge' | 'configuring' | 'available' | 'ready' | 'waiting' | 'receiving';
type Reply = { publicKey?: string; state?: Step; digest?: string; username?: string; password?: string };
const enrollmentStages = ['Device', 'Verify', 'MQTT settings', 'First packet'] as const;
const stageByStep: Record<Step, number> = {
  loading: 0, start: 0, challenge: 1, configuring: 2, available: 2, ready: 3, waiting: 3, receiving: 3,
};


export type ConnectedObserver = {
  publicKey: string;
  reconnect: () => Promise<void>;
  sign: (digest: string) => Promise<string>;
  applyMqtt?: (username: string, password: string) => Promise<void>;
};

class EnrollmentError extends Error {
  constructor(readonly status: number, message: string) { super(message); }
}

async function post(action: string, body: object = {}, signal?: AbortSignal): Promise<Reply> {
  const r = await fetch('/api/mqtt-enrollment/' + action, {
    method: 'POST', credentials: 'same-origin', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body), cache: 'no-store', signal,
  });
  if (!r.ok) throw new EnrollmentError(r.status, r.status === 401 ? 'Your owner session changed. Sign in again to link this repeater.' : r.status === 422 ? 'Invalid username.' : r.status === 410 ? 'This enrollment session has expired.' :
    r.status === 409 ? 'Check the signature. If the username or device is already registered, start again with another username or use account recovery.' :
    r.status === 429 ? 'Too many requests. Wait a minute and try again.' : 'Enrollment service unavailable. Try again.');
  return r.json();
}

async function deviceStatus(publicKey: string | undefined, expectedOwner: string | null, claim: boolean, signal?: AbortSignal) {
  const body = { expectedOwner, ...(publicKey && { publicKey }), ...(claim && { claim: true }) };
  const reply = await post('status', body, signal);
  if (publicKey && reply.publicKey !== publicKey) throw new Error('The enrollment service could not verify the connected repeater.');
  return reply;
}

export function DeviceEnrollmentForm({ ownerUsername, device, linkOnly = false, onReturnToOwner, linkStatusConflict }: {
  ownerUsername?: string; device?: ConnectedObserver; linkOnly?: boolean; onReturnToOwner?: () => void;
  linkStatusConflict?: string;
}) {
  const { mqttEnrollmentUrl, mqttEnrollmentTopic } = getCurrentSite();
  const [handle, setHandle] = useState('');
  const [key, setKey] = useState('');
  const [sig, setSig] = useState('');
  const [digest, setDigest] = useState('');
  const [step, setStep] = useState<Step>('loading');
  const [credentials, setCredentials] = useState<Reply>({});
  const [existingPassword, setExistingPassword] = useState('');
  const [mqttApplied, setMqttApplied] = useState(false);
  const publicKey = device?.publicKey;
  // A previous device may still have a valid verification cookie. For a new
  // manual owner link, only poll against the key submitted for this attempt.
  const statusKey = publicKey ?? (linkOnly && key ? key.trim().toUpperCase() : undefined);
  const expectedOwner = ownerUsername ?? null;
  const applyMqtt = device?.applyMqtt;
  const mqttReady = step === 'ready' || step === 'waiting' || step === 'receiving';
  const linked = Boolean(ownerUsername) && (mqttReady || step === 'available');
  const [signInRequired, setSignInRequired] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  useEffect(() => {
    if (linkOnly && !publicKey) {
      setStep('start');
      return;
    }
    const controller = new AbortController();
    deviceStatus(publicKey, expectedOwner, false, controller.signal).then(r => {
      if (controller.signal.aborted) return;
      if (r.digest) setDigest(r.digest);
      setCredentials(r);
      setStep(r.state ?? 'start');
    }).catch(e => {
      if (!controller.signal.aborted) {
        setStep('start');
        if (e instanceof EnrollmentError && e.status === 401) setSignInRequired(true);
        else if (e instanceof EnrollmentError && e.status === 422) setError(e.message);
      }
    });
    return () => controller.abort();
  }, [expectedOwner, publicKey, linkOnly]);
  useEffect(() => {
    if (linkOnly && linked) return;
    if (step !== 'configuring' && step !== 'ready' && step !== 'waiting') return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    const poll = async () => {
      try {
        const r = await deviceStatus(statusKey, expectedOwner, false, controller.signal);
        if (controller.signal.aborted) return;
        if (r.state) setStep(r.state);
        if (r.username) setCredentials(previous => ({ ...previous, username: r.username }));
      } catch (e) {
        if (controller.signal.aborted) return;
        setError(linkOnly && linkStatusConflict && e instanceof EnrollmentError && e.status === 409
          ? linkStatusConflict : (e as Error).message);
        if (e instanceof EnrollmentError && e.status === 401) { setSignInRequired(true); setStep('start'); return; }
        if (e instanceof EnrollmentError && (e.status === 410 || e.status === 422 || (statusKey && e.status === 409))) { setStep('start'); setCredentials({}); return; }
      }
      if (!controller.signal.aborted) timer = setTimeout(poll, 5000);
    };
    timer = setTimeout(poll, 5000);
    return () => { controller.abort(); clearTimeout(timer); };
  }, [expectedOwner, linked, linkOnly, linkStatusConflict, statusKey, step]);
  if (signInRequired) return <p role="alert">Your owner session changed. <Link reloadDocument to="/login">Open the owner dashboard to sign in.</Link></p>;
  if (linkOnly && linked) return <div className="observer-registration">
    <p role="status">Repeater linked to <strong>{ownerUsername}</strong>.</p>
    <Link className="site-btn site-btn--primary" to="/login" onClick={onReturnToOwner}>Open owner dashboard</Link>
  </div>;
  return <form className="observer-registration" onSubmit={async e => {
    e.preventDefault();
    setBusy(true); setError('');
    try {
      if (step === 'start') {
        const r = await post('start', { publicKey: statusKey ?? key.trim(), expectedOwner, handle: ownerUsername ? undefined : handle });
        setDigest(r.digest!); setStep('challenge');
      } else if (step === 'challenge') {
        const signature = device ? await device.sign(digest) : sig.trim();
        await post('prove', { signature, expectedOwner });
        setSig(''); setStep('configuring');
      } else if (step === 'available') {
        const r = await deviceStatus(publicKey, expectedOwner, true);
        setCredentials(r); setStep(r.state ?? 'configuring');
      }
    } catch (e) {
      setError(ownerUsername && e instanceof EnrollmentError && e.status === 409
        ? 'Check the signature and that this repeater is available to link to your account.'
        : (e as Error).message);
      if (e instanceof EnrollmentError && e.status === 401) setSignInRequired(true);
      if (e instanceof EnrollmentError && (e.status === 422 || e.status === 410)) {
        setStep('start');
        setSig('');
        setDigest('');
        setCredentials({});
      }
    } finally { setBusy(false); }
  }}>
    {ownerUsername && <p>Owner account <strong>{ownerUsername}</strong></p>}
    <ol className="enrollment-progress" aria-label="Enrollment progress">
      {(linkOnly ? ['Device', 'Verify', 'Link'] : enrollmentStages).map((stage, index) => <li key={stage} aria-current={index === stageByStep[step] ? 'step' : undefined}>{stage}</li>)}
    </ol>
    {step === 'loading' && <p role="status">Checking enrollment session…</p>}
    {step === 'start' && <>{!ownerUsername && <><label>Choose your MQTT username
      <input required value={handle} maxLength={24} pattern={'[a-z][a-z0-9\\-]{0,23}'} autoCapitalize="none" spellCheck={false}
        onInvalid={e => e.currentTarget.setCustomValidity('Invalid username.')}
        onChange={e => { e.target.setCustomValidity(''); setHandle(e.target.value); setError(''); }} aria-describedby="mqtt-username-help" /></label>
      <p id="mqtt-username-help">Start with a lowercase letter. Use up to 24 lowercase letters, digits or hyphens.</p></>}
      {publicKey ? <p>Connected repeater <code>{publicKey.slice(0, 12)}</code></p>
        : <label>Device public key<input required readOnly={busy} value={key} maxLength={64} pattern="[0-9A-Fa-f]{64}" onChange={e => setKey(e.target.value)} /></label>}
      <button className="site-btn site-btn--primary" disabled={busy}>Get verification challenge</button></>}
    {step === 'challenge' && device && <>
      <p>Keep the repeater plugged in. It signs the challenge over USB to prove ownership.</p>
      <button className="site-btn site-btn--primary" disabled={busy}>Sign and verify over USB</button>
    </>}
    {step === 'challenge' && !device && <><p>Connect your repeater over USB. Run <code>mqtt enroll {digest}</code> in its serial console within ten minutes.</p>
      <p>On a Linux bridge, use the <a href="https://github.com/gadgethd/ukmesh/blob/ukmesh-dev/scripts/sign-mqtt-enrollment.py">UKMesh Linux signing helper</a> with this digest, the observer public key and the path to its local identity file.</p>
      {observerSerial() && <button type="button" className="site-btn site-btn--ghost" disabled={busy} onClick={async () => {
        setBusy(true); setError('');
        try { setSig(await signWithObserver(digest)); } catch { setError('USB signing did not finish. Close other serial tools or paste the signature below.'); }
        finally { setBusy(false); }
      }}>Sign with USB device</button>}
      <label>Device signature<input required value={sig} pattern="[0-9A-Fa-f]{128}" maxLength={128} autoComplete="off" onChange={e => setSig(e.target.value)} /></label>
      <button className="site-btn site-btn--primary" disabled={busy}>Verify ownership</button></>}
    {step === 'configuring' && <p role="status">{linkOnly ? 'Linking the repeater to your dashboard…' : 'Configuring broker access…'}</p>}
    {linked && <p role="status">Repeater linked. <Link to="/login" onClick={onReturnToOwner}>Open owner dashboard</Link></p>}
    {step === 'available' && <button className="site-btn site-btn--primary" disabled={busy}>{ownerUsername ? 'Continue to MQTT setup' : 'Show MQTT settings'}</button>}
    {mqttReady && <>
      <dl className="enrollment-credentials">
        <div><dt>Broker</dt><dd><code>{mqttEnrollmentUrl}</code></dd></div>
        <div><dt>Username</dt><dd><code>{credentials.username}</code></dd></div>
        <div><dt>Packet topic</dt><dd><code>{mqttEnrollmentTopic}</code></dd></div>
      </dl>
      {credentials.password && <p>Save your MQTT password now. It is displayed once. <code>{credentials.password}</code></p>}
      {applyMqtt && step !== 'receiving' ? <>
        <p>This writes the DEV broker to MQTT slot 1 on the connected repeater.</p>
        {!credentials.password && <label>Existing MQTT password
          <input type="password" autoComplete="current-password" value={existingPassword} onChange={event => setExistingPassword(event.target.value)} />
        </label>}
        <button type="button" className="site-btn site-btn--primary" disabled={busy || mqttApplied || !credentials.username || !(credentials.password || existingPassword)} onClick={async () => {
          setBusy(true); setError('');
          try {
            await applyMqtt(credentials.username!, credentials.password ?? existingPassword);
            setExistingPassword(''); setMqttApplied(true);
          } catch (e) {
            setError((e as Error).message);
          } finally {
            setBusy(false);
          }
        }}>{mqttApplied ? 'MQTT settings applied' : 'Apply MQTT settings over USB'}</button>
        {mqttApplied && <p>Send a packet from a nearby MeshCore radio. The repeater can also forward traffic it hears.</p>}
      </> : !device && <>
        <p>Use WebSockets with TLS certificate verification and username/password authentication. Set your IATA code and packet topic, then reconnect the observer.</p>
        {!credentials.password && <p>{ownerUsername ? 'Use the MQTT password you already use for this account.'
          : 'If you missed the one-time password display, use account recovery below.'}</p>}
      </>}
      <p role="status">{step === 'receiving' ? 'Packet received. Your observer is connected.' : 'Waiting for a packet from your observer…'}</p></>}
    {device && (step === 'challenge' || step === 'ready' || step === 'waiting') && (
      <button type="button" className="site-btn site-btn--ghost" disabled={busy} onClick={async () => {
        setBusy(true); setError('');
        try { await device.reconnect(); }
        catch { setError('Reconnect the original DEV MCRS repeater over USB.'); }
        finally { setBusy(false); }
      }}>Reconnect USB</button>
    )}
    {(step === 'challenge' || (step === 'receiving' && !device)) && <button type="button" className="site-btn site-btn--ghost" disabled={busy} onClick={() => {
      setStep('start'); setCredentials({}); setSig(''); setDigest(''); setKey(''); setError('');
    }}>{step === 'receiving' ? 'Enroll another observer' : 'Start a new challenge'}</button>}
    {error && <p role="alert">{error}</p>}
  </form>;
}
