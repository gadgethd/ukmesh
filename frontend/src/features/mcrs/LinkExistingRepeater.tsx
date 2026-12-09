import { useRef, useState } from 'react';
import { Link } from 'react-router';
import { DeviceEnrollmentForm, type ConnectedObserver } from '../../components/DeviceEnrollmentForm.js';
import { useEnrollmentOptions } from '../../components/ObserverRegistrationForm.js';
import { checkDevice, readPublicKey, signChallenge, withMcrsConsole } from './serial.js';

export function LinkExistingRepeater() {
  const options = useEnrollmentOptions();
  const port = useRef<SerialPort | null>(null);
  const [device, setDevice] = useState<ConnectedObserver>();
  const [connecting, setConnecting] = useState(false);
  const [error, setError] = useState('');
  const serial = window.top === window && window.isSecureContext ? navigator.serial : undefined;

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

  return <div className="site-content mcrs-page">
    <header className="mcrs-header">
      <Link to="/login">Owner dashboard</Link>
      <h1>Link a repeater</h1>
      <p>Attach a repeater running MCRS or MeshCore-MQTT firmware with USB enrollment support.</p>
    </header>
    <section className="mcrs-panel" aria-label="Repeater ownership">
      {!options ? <p role="status">Checking owner session…</p>
        : !options.enabled ? <p role="alert">Self-service linking is unavailable right now.</p>
        : !options.ownerUsername ? <p><Link to="/login">Sign in to the owner dashboard</Link> to link a repeater.</p>
        : device ? <DeviceEnrollmentForm key={device.publicKey} ownerUsername={options.ownerUsername} linkOnly device={device} />
        : <>
          <p>Linking to <strong>{options.ownerUsername}</strong>. Your repeater signs a challenge using its existing identity.</p>
          {!serial && <p>USB linking needs desktop Chrome or Edge. You can also enter the public key and a signature from your serial console or Linux bridge.</p>}
          <div className="mcrs-actions">
            {serial && <button className="site-btn site-btn--primary" disabled={connecting} onClick={connect}>
              {connecting ? 'Connecting…' : 'Connect repeater over USB'}
            </button>}
            <Link className="site-btn site-btn--ghost" to="/flash?mode=manual">Enter proof manually</Link>
          </div>
          {error && <p className="mcrs-error" role="alert">{error}</p>}
        </>}
    </section>
  </div>;
}
