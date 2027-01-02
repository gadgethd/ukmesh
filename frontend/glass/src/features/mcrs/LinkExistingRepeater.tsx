import { hasGuidedFlasher } from './guidedEnabled.js';
import { GuidedEntry } from './guided/Entry.js';
import { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { Link } from 'react-router';
import { DeviceEnrollmentForm, type ConnectedObserver } from '../../components/DeviceEnrollmentForm.js';
import { useEnrollmentOptions } from '../../components/ObserverRegistrationForm.js';
import { checkDevice, readPublicKey, signChallenge, withMcrsConsole } from './serial.js';

const Flasher = lazy(() => import('./McrsFlashPage.js').then(module => ({ default: module.Flasher })));

export function LinkExistingRepeater(props: { account:string|null; onReturnToOwner:()=>void }) {
  if (hasGuidedFlasher()) return <GuidedEntry initial="link" owner={props.account} onReturnToOwner={props.onReturnToOwner}/>;
  return <ConventionalLink {...props}/>;
}

function ConventionalLink({ account, onReturnToOwner }: {
  account: string | null;
  onReturnToOwner: () => void;
}) {
  const options = useEnrollmentOptions();
  const heading = useRef<HTMLHeadingElement>(null);
  const port = useRef<SerialPort | null>(null);
  const [device, setDevice] = useState<ConnectedObserver>();
  const [mode, setMode] = useState<'choose' | 'manual' | 'flash'>('choose');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const serial = window.top === window && window.isSecureContext ? navigator.serial : undefined;

  useEffect(() => { heading.current?.focus(); }, []);

  const connect = async () => {
    if (!serial || busy) return;
    setBusy(true);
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
    } catch (error) {
      if (error instanceof DOMException && error.name === 'NotFoundError') return;
      setError('Could not read the repeater identity. Check the USB cable, close other serial tools and try again.');
    } finally {
      setBusy(false);
    }
  };

  return <section className="owner-link-repeater" aria-labelledby="owner-link-repeater-title">
    <div className="owner-head">
      <h2 id="owner-link-repeater-title" className="radio-owner-title" ref={heading} tabIndex={-1}>Link a repeater</h2>
      {!busy && <Link className="site-btn site-btn--ghost" to="/login" onClick={onReturnToOwner}>Back to my repeaters</Link>}
    </div>
    {!options ? <p role="status">Checking owner session…</p>
      : !options.enabled ? <p role="alert">Self-service linking is unavailable right now. Try again later.</p>
      : !account || options.ownerUsername !== account ? (
        <p role="alert">Your owner session changed. <Link reloadDocument to="/login?view=link-repeater">Check your account and sign in again.</Link></p>
      ) : mode === 'flash' ? (
        <Suspense fallback={<p role="status">Loading board setup…</p>}>
          <Flasher manual={false} owner={account} onBusyChange={setBusy} onReturnToOwner={onReturnToOwner} />
        </Suspense>
      ) : device || mode === 'manual' ? (
        <DeviceEnrollmentForm key={device?.publicKey ?? 'manual'} ownerUsername={account}
          linkStatusConflict="We couldn’t confirm the link. Check My repeaters before starting another challenge."
          linkOnly device={device} onReturnToOwner={onReturnToOwner} />
      ) : <>
        <p>After verification, your repeater will appear under <strong>{account}</strong> and use your existing MQTT account.</p>
        <div className="owner-link-methods">
          <section>
            <h3>Existing repeater</h3>
            <p>{serial ? 'Connect your MCRS or MeshCore-MQTT repeater with a USB data cable, or verify it using its public key.'
              : 'Enter your repeater’s public key and sign the challenge on the device. USB setup is available in desktop Chrome or Edge.'}</p>
            <div className="owner-head__actions">
              {serial && <button type="button" className="site-btn site-btn--primary" disabled={busy} onClick={connect}>
                {busy ? 'Connecting…' : 'Connect repeater over USB'}
              </button>}
              <button type="button" className={serial ? 'site-btn site-btn--ghost' : 'site-btn site-btn--primary'}
                disabled={busy} onClick={() => setMode('manual')}>Enter proof manually</button>
            </div>
            {error && <p role="alert">{error}</p>}
          </section>
          {serial && <section>
            <h3>New board</h3>
            <p>Install MCRS, configure Wi-Fi and link the new repeater to this account in one setup.</p>
            <div className="owner-head__actions">
              <button type="button" className="site-btn site-btn--ghost" disabled={busy} onClick={() => setMode('flash')}>Set up a new board</button>
            </div>
          </section>}
        </div>
      </>}
  </section>;
}
