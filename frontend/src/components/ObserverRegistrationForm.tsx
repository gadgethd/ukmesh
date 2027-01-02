import './observer-registration.css';
import { DeviceEnrollmentForm, type ConnectedObserver } from './DeviceEnrollmentForm.js';
import { FormEvent, useEffect, useRef, useState } from 'react';
import { fetchJson } from '../utils/api.js';

export function OperatorRegistrationForm() {
  const [publicKey, setPublicKey] = useState('');
  const [iata, setIata] = useState('');
  const [name, setName] = useState('');
  const [contact, setContact] = useState('');
  const [message, setMessage] = useState<{text:string; error:boolean} | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const request = useRef<AbortController | null>(null);
  useEffect(() => () => request.current?.abort(), []);

  const submit = (event: FormEvent) => {
    event.preventDefault();
    setSubmitting(true);
    setMessage(null);
    request.current?.abort();
    const controller = new AbortController();
    request.current = controller;
    fetchJson('/api/observers/register', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ publicKey, iata, name, contact }),
      signal: controller.signal,
    }, { maxBytes: 64 * 1024, readErrorMessage: true,
      validate: (value): value is { requestId: string; status?:string } => !!value && typeof value === 'object'
        && 'requestId' in value && typeof value.requestId === 'string',
    })
      .then((value) => {
        if (controller.signal.aborted) return;
        setMessage({error:false, text:value.status==='already_received'
          ? `We already received request ${value.requestId}. You don’t need to submit it again.`
          : `Request ${value.requestId} received. An operator will review it before setting up MQTT access.`});
      })
      .catch((error: Error) => { if (!controller.signal.aborted) setMessage({error:true,text:error.message}); })
      .finally(() => { if (!controller.signal.aborted) setSubmitting(false); });
  };

  return (
    <form className="observer-registration" onSubmit={submit}>
      <p>For a configured observer or Linux bridge, request MQTT access from a UK Mesh operator. They’ll review the details and use your contact information to follow up.</p>
      <label>Observer public key<input value={publicKey} onChange={(event) => setPublicKey(event.target.value)} spellCheck={false} pattern="[A-Fa-f0-9]{64}" title="Enter the 64 hexadecimal characters of your public key" required /></label>
      <label>Reporting area (IATA)<input value={iata} onChange={(event) => setIata(event.target.value.toUpperCase())} pattern="[A-Z0-9]{2,8}" title="Enter your area code, for example MME" maxLength={8} required /></label>
      <label>Display name (optional)<input value={name} onChange={(event) => setName(event.target.value)} maxLength={100} /></label>
      <label>Discord username or email address<input value={contact} onChange={(event) => setContact(event.target.value)} minLength={3} maxLength={200} required /></label>
      <button type="submit" className="site-btn site-btn--primary" disabled={submitting}>
        {submitting ? 'Submitting…' : 'Request manual registration'}
      </button>
      {message && <p className="prose-note" role={message.error?'alert':'status'}>{message.text}</p>}
    </form>
  );
}

type EnrollmentOptions = { enabled: boolean; ownerUsername?: string; signedOut?: boolean };

export function useEnrollmentOptions() {
  const [options, setOptions] = useState<EnrollmentOptions | null>(null);
  useEffect(() => {
    const request = new AbortController();
    fetch('/api/mqtt-enrollment/options', { cache: 'no-store', credentials: 'same-origin', signal: request.signal })
      .then(async response => {
        if (response.status === 401) return { enabled: true, signedOut: true };
        if (!response.ok) return { enabled: false };
        const value = await response.json();
        const ownerUsername = value.existingOwner === true && typeof value.ownerUsername === 'string' && value.ownerUsername
          ? value.ownerUsername : undefined;
        return { enabled: value.enabled === true, ownerUsername };
      })
      .then(value => { if (!request.signal.aborted) setOptions(value); })
      .catch(() => { if (!request.signal.aborted) setOptions({ enabled: false }); });
    return () => request.abort();
  }, []);
  return options;
}

export function ObserverRegistrationForm({ device }: { device?: ConnectedObserver } = {}) {
  const options = useEnrollmentOptions();
  if (!options) return <p role="status">Checking enrollment availability…</p>;
  if (options.signedOut) return <p>Your session has expired. <a href="/login">Sign in to link your repeater.</a></p>;
  if (!options.enabled && device) return <p role="alert">Self-service enrollment is unavailable. Try again later or open manual registration.</p>;
  if (!options.enabled) return <OperatorRegistrationForm />;
  return <><DeviceEnrollmentForm ownerUsername={options.ownerUsername} device={device} /><details><summary>Request help with older firmware or account recovery</summary>
    <OperatorRegistrationForm /></details></>;
}
