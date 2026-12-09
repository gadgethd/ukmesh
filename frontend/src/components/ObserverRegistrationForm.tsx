import './observer-registration.css';
import { DeviceEnrollmentForm, type ConnectedObserver } from './DeviceEnrollmentForm.js';
import { FormEvent, useEffect, useRef, useState } from 'react';
import { fetchJson } from '../utils/api.js';

function OperatorRegistrationForm() {
  const [publicKey, setPublicKey] = useState('');
  const [iata, setIata] = useState('');
  const [name, setName] = useState('');
  const [contact, setContact] = useState('');
  const [message, setMessage] = useState<string | null>(null);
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
      validate: (value): value is { requestId: string } => !!value && typeof value === 'object'
        && 'requestId' in value && typeof value.requestId === 'string',
    })
      .then((value) => {
        if (controller.signal.aborted) return;
        setMessage(`Request ${value.requestId ?? ''} submitted. An operator will provision the MQTT account.`);
      })
      .catch((error: Error) => { if (!controller.signal.aborted) setMessage(error.message); })
      .finally(() => { if (!controller.signal.aborted) setSubmitting(false); });
  };

  return (
    <form className="observer-registration" onSubmit={submit}>
      <label>Observer public key<input value={publicKey} onChange={(event) => setPublicKey(event.target.value)} maxLength={64} required /></label>
      <label>IATA region<input value={iata} onChange={(event) => setIata(event.target.value.toUpperCase())} maxLength={8} required /></label>
      <label>Display name<input value={name} onChange={(event) => setName(event.target.value)} maxLength={100} /></label>
      <label>Discord/email contact<input value={contact} onChange={(event) => setContact(event.target.value)} maxLength={200} required /></label>
      <button type="submit" className="site-btn site-btn--primary" disabled={submitting}>
        {submitting ? 'Submitting…' : 'Request MQTT observer user'}
      </button>
      {message && <p className="prose-note" role="status">{message}</p>}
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
