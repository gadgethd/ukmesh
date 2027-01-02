import { hasGuidedFlasher } from './guidedEnabled.js';
import { GuidedEntry } from './guided/Entry.js';
import { useEffect, useRef, useState } from 'react';
import { Link } from 'react-router';
import { DeviceEnrollmentForm, type ConnectedObserver } from '../../components/DeviceEnrollmentForm.js';
import { useEnrollmentOptions } from '../../components/ObserverRegistrationForm.js';
import { checkDevice, readPublicKey, signChallenge, withMcrsConsole } from './serial.js';

export function LinkExistingRepeater(props: { onReturnToOwner:()=>void }) {
  if (hasGuidedFlasher()) return <GuidedEntry initial="link" onReturnToOwner={props.onReturnToOwner}/>;
  return <ConventionalLink {...props}/>;
}

function ConventionalLink({ onReturnToOwner }: { onReturnToOwner: () => void }) {
  const options = useEnrollmentOptions();
  const heading = useRef<HTMLHeadingElement>(null);
  const port = useRef<SerialPort | null>(null);
  const [device, setDevice] = useState<ConnectedObserver>();
  const [manual, setManual] = useState(false);
  const [connecting, setConnecting] = useState(false);
  const [error, setError] = useState('');
  const serial = window.top === window && window.isSecureContext ? navigator.serial : undefined;

  useEffect(() => { heading.current?.focus(); }, []);

  const connect = async () => {
    if (!serial) return;
    setConnecting(true);
    setError('');
    try {
      const selected = await serial.requestPort();
      const publicKey = await withMcrsConsole(selected, readPublicKey);
      port.current = selected;
      setDevice({
        publicKey,
        sign: digest => withMcrsConsole(port.current!, command => signChallenge(command, publicKey, digest)),
        reconnect: async () => {
          const replacement = await serial.requestPort();
          await withMcrsConsole(replacement, command => checkDevice(command, publicKey));
          port.current = replacement;
        },
      });
    } catch {
      setError('Could not read the repeater identity. Check the USB cable, close other serial tools and try again.');
    } finally {
      setConnecting(false);
    }
  };

  return <section className="prose-section owner-link-repeater" aria-labelledby="owner-link-repeater-title">
    <div className="owner-head">
      <h2 id="owner-link-repeater-title" ref={heading} tabIndex={-1}>Link a repeater</h2>
      <Link className="site-btn site-btn--ghost" to="/login" onClick={onReturnToOwner}>Close</Link>
    </div>
    <p>Attach a repeater running MCRS or MeshCore-MQTT firmware with USB enrollment support.</p>
    {!options ? <p role="status">Checking owner session…</p>
      : !options.enabled ? <p role="alert">Self-service linking is unavailable right now.</p>
      : !options.ownerUsername ? <p>Sign in again to link a repeater.</p>
      : device || manual ? <DeviceEnrollmentForm key={device?.publicKey ?? 'manual'} ownerUsername={options.ownerUsername}
          linkOnly device={device} onReturnToOwner={onReturnToOwner} />
      : <>
        <p>Linking to <strong>{options.ownerUsername}</strong>. Your repeater signs a challenge using its existing identity.</p>
        <div className="prose-actions">
          {serial && <button className="site-btn site-btn--primary" disabled={connecting} onClick={connect}>
            {connecting ? 'Connecting…' : 'Connect repeater over USB'}
          </button>}
          <button type="button" className="site-btn site-btn--ghost" disabled={connecting} onClick={() => setManual(true)}>Enter proof manually</button>
        </div>
        {error && <p role="alert">{error}</p>}
      </>}
  </section>;
}
