import { observerSerial, signWithObserver } from './observerSerial.js';
import { useEffect, useState } from 'react';
import { getCurrentSite } from '../config/site.js';

type Step = 'loading' | 'start' | 'challenge' | 'configuring' | 'available' | 'ready' | 'waiting' | 'receiving';
type Reply = { state?: Step; digest?: string; username?: string; password?: string };
const enrollmentStages = ['Device', 'Verify', 'MQTT settings', 'First packet'] as const;
const stageByStep: Record<Step, number> = {
  loading: 0, start: 0, challenge: 1, configuring: 2, available: 2, ready: 3, waiting: 3, receiving: 3,
};


class EnrollmentError extends Error {
  constructor(readonly status: number, message: string) { super(message); }
}

async function post(action: string, body: object = {}, signal?: AbortSignal): Promise<Reply> {
  const r = await fetch('/api/mqtt-enrollment/' + action, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body), cache: 'no-store', signal,
  });
  if (!r.ok) throw new EnrollmentError(r.status, r.status === 422 ? 'Invalid username.' : r.status === 410 ? 'This enrollment session has expired.' :
    r.status === 409 ? 'Check the signature. If the username or device is already registered, start again with another username or use account recovery.' :
    r.status === 429 ? 'Too many requests. Wait a minute and try again.' : 'Enrollment service unavailable. Try again.');
  return r.json();
}

export function DeviceEnrollmentForm({ existingOwner }: { existingOwner: boolean }) {
  const { mqttEnrollmentUrl, mqttEnrollmentTopic } = getCurrentSite();
  const [handle, setHandle] = useState('');
  const [key, setKey] = useState('');
  const [sig, setSig] = useState('');
  const [digest, setDigest] = useState('');
  const [step, setStep] = useState<Step>('loading');
  const [credentials, setCredentials] = useState<Reply>({});
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  useEffect(() => {
    const controller = new AbortController();
    post('status', {}, controller.signal).then(r => {
      if (controller.signal.aborted) return;
      if (r.digest) setDigest(r.digest);
      setCredentials(r);
      setStep(r.state ?? 'start');
    }).catch(e => {
      if (!controller.signal.aborted) {
        setStep('start');
        if (e instanceof EnrollmentError && e.status === 422) setError(e.message);
      }
    });
    return () => controller.abort();
  }, []);
  useEffect(() => {
    if (step !== 'configuring' && step !== 'ready' && step !== 'waiting') return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    const poll = async () => {
      try {
        const r = await post('status', {}, controller.signal);
        if (controller.signal.aborted) return;
        if (r.state) setStep(r.state);
        setError('');
      } catch (e) {
        if (controller.signal.aborted) return;
        setError((e as Error).message);
        if (e instanceof EnrollmentError && (e.status === 410 || e.status === 422)) { setStep('start'); setCredentials({}); return; }
      }
      if (!controller.signal.aborted) timer = setTimeout(poll, 5000);
    };
    timer = setTimeout(poll, 5000);
    return () => { controller.abort(); clearTimeout(timer); };
  }, [step]);
  return <form className="observer-registration" onSubmit={async e => {
    e.preventDefault();
    setBusy(true); setError('');
    try {
      if (step === 'start') {
        const r = await post('start', { publicKey: key.trim(), handle: existingOwner ? undefined : handle });
        setDigest(r.digest!); setStep('challenge');
      } else if (step === 'challenge') {
        await post('prove', { signature: sig.trim() });
        setSig(''); setStep('configuring');
      } else if (step === 'available') {
        const r = await post('status', { claim: true });
        setCredentials(r); setStep(r.state ?? 'configuring');
      }
    } catch (e) {
      setError((e as Error).message);
      if (e instanceof EnrollmentError && (e.status === 422 || e.status === 410)) {
        setStep('start');
        setSig('');
        setDigest('');
        setCredentials({});
      }
    } finally { setBusy(false); }
  }}>
    <ol className="enrollment-progress" aria-label="Enrollment progress">
      {enrollmentStages.map((stage, index) => <li key={stage} aria-current={index === stageByStep[step] ? 'step' : undefined}>{stage}</li>)}
    </ol>
    {step === 'loading' && <p role="status">Checking enrollment session…</p>}
    {step === 'start' && <>{!existingOwner && <><label>Choose your MQTT username
      <input required value={handle} maxLength={24} pattern={'[a-z][a-z0-9\\-]{0,23}'} autoCapitalize="none" spellCheck={false}
        onInvalid={e => e.currentTarget.setCustomValidity('Invalid username.')}
        onChange={e => { e.target.setCustomValidity(''); setHandle(e.target.value); setError(''); }} aria-describedby="mqtt-username-help" /></label>
      <p id="mqtt-username-help">Start with a lowercase letter. Use up to 24 lowercase letters, digits or hyphens.</p></>}
      <label>Device public key<input required value={key} maxLength={64} pattern="[0-9A-Fa-f]{64}" onChange={e => setKey(e.target.value)} /></label>
      <button className="site-btn site-btn--primary" disabled={busy}>Get verification challenge</button></>}
    {step === 'challenge' && <><p>Connect your repeater over USB. Run <code>mqtt enroll {digest}</code> in its serial console within ten minutes.</p>
      <p>On a Linux bridge, use the <a href="https://github.com/gadgethd/ukmesh/blob/ukmesh-dev/scripts/sign-mqtt-enrollment.py">UKMesh Linux signing helper</a> with this digest, the observer public key and the path to its local identity file.</p>
      {observerSerial() && <button type="button" className="site-btn site-btn--ghost" disabled={busy} onClick={async () => {
        setBusy(true); setError('');
        try { setSig(await signWithObserver(digest)); } catch { setError('USB signing did not finish. Close other serial tools or paste the signature below.'); }
        finally { setBusy(false); }
      }}>Sign with USB device</button>}
      <label>Device signature<input required value={sig} pattern="[0-9A-Fa-f]{128}" maxLength={128} autoComplete="off" onChange={e => setSig(e.target.value)} /></label>
      <button className="site-btn site-btn--primary" disabled={busy}>Verify ownership</button></>}
    {step === 'configuring' && <p role="status">Configuring broker access…</p>}
    {step === 'available' && <button className="site-btn site-btn--primary" disabled={busy}>Show MQTT settings</button>}
    {['ready','waiting','receiving'].includes(step) && <>
      <dl className="enrollment-credentials">
        <div><dt>Broker</dt><dd><code>{mqttEnrollmentUrl}</code></dd></div>
        <div><dt>Username</dt><dd><code>{credentials.username}</code></dd></div>
        <div><dt>Packet topic</dt><dd><code>{mqttEnrollmentTopic}</code></dd></div>
      </dl>
      {credentials.password && <p>Save your MQTT password now. It is displayed once. <code>{credentials.password}</code></p>}
      <p>Use WebSockets with TLS certificate verification and username/password authentication. Set your IATA code and packet topic, then reconnect the observer.</p>
      {!credentials.password && <p>Use your existing MQTT password. If you missed the one-time display, use account recovery below.</p>}
      <p role="status">{step === 'receiving' ? 'Packet received. Your observer is connected.' : 'Waiting for a packet from your observer…'}</p></>}
    {(step === 'challenge' || step === 'receiving') && <button type="button" className="site-btn site-btn--ghost" disabled={busy} onClick={() => {
      setStep('start'); setCredentials({}); setSig(''); setDigest(''); setKey(''); setError('');
    }}>{step === 'receiving' ? 'Enroll another observer' : 'Start a new challenge'}</button>}
    {error && <p role="alert">{error}</p>}
  </form>;
}
