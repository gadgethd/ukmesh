import { hasGuidedFlasher } from './guidedEnabled.js';
import { GuidedEntry } from './guided/Entry.js';
import { SitePageHeader } from '../../pages/shared/SitePageHeader.js';
import { useEffect, useRef, useState, type FormEvent } from 'react';
import { Link, Navigate, useLocation } from 'react-router';
import { ObserverRegistrationForm } from '../../components/ObserverRegistrationForm.js';
import { DeviceEnrollmentForm } from '../../components/DeviceEnrollmentForm.js';
import { boards, loadFirmware, loadFirmwareCatalog } from './firmware.js';
import { checkDevFirmware, checkDevice, readPublicKey, readWifiStatus, signChallenge, withMcrsConsole } from './serial.js';
import { writeMqttSettings, writeRepeaterSettings, type RepeaterSettings } from './settings.js';
import './mcrs-flash.css';
import '../../pages/radio-journey.css';
import { NavigationIcon } from '../../pages/shared/SiteNavigation.js';

const stages = ['Firmware', 'Repeater setup', 'Wi-Fi check', 'Registration'];
const emptySettings: RepeaterSettings = {
  ssid: '', wifiPassword: '', name: '', adminPassword: '', confirmPassword: '',
  region: '', ownerInfo: '', latitude: '', longitude: '', iata: '',
};

export function McrsFlashPage() {
  const { search } = useLocation();
  const mode = new URLSearchParams(search).get('mode');
  if (mode === 'link') return <Navigate to="/login?view=link-repeater" replace />;
  if (mode!=='manual' && hasGuidedFlasher()) {
    const initial=mode==='update'||mode==='register'||mode==='remote'||mode==='migrate'?mode:'home';
    return <GuidedEntry key={initial} initial={initial}/>;
  }
  return <Flasher manual={mode === 'manual'} />;
}

function ExistingObserverNote() {
  return <div className="existing-observer">
    <h3>Already a UK Mesh observer?</h3>
    <p>Skip this setup. <Link to="/login?view=link-repeater">Link a repeater in the owner portal</Link> to add it to your existing account after verification.</p>
  </div>;
}

export function Flasher({ manual, owner, onBusyChange, onReturnToOwner }: {
  manual: boolean;
  owner?: string;
  onBusyChange?: (busy: boolean) => void;
  onReturnToOwner?: () => void;
}) {
  const [stage, setStage] = useState(0);
  const [settings, setSettings] = useState(emptySettings);
  const [catalog, setCatalog] = useState<Awaited<ReturnType<typeof loadFirmwareCatalog>>>();
  const [catalogError, setCatalogError] = useState(false);
  const [boardId, setBoardId] = useState('');
  const [confirmed, setConfirmed] = useState(false);
  const [progress, setProgress] = useState<number | null>(null);
  const [revision, setRevision] = useState('');
  const [publicKey, setPublicKey] = useState('');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const port = useRef<SerialPort | null>(null);
  const stageTitle = useRef<HTMLHeadingElement>(null);
  const serial = window.top === window && window.isSecureContext && navigator.serial ? navigator.serial : undefined;
  const board = boards.find(item => item.id === boardId);
  const firmware = board && catalog?.[board.id];
  // A board started in the portal is always tied to that signed-in owner.
  // The public registration form may offer account creation on a guest session.
  const Registration = owner ? DeviceEnrollmentForm : ObserverRegistrationForm;

  useEffect(() => {
    if (manual || catalog) return;
    setCatalogError(false);
    const controller = new AbortController();
    loadFirmwareCatalog(controller.signal).then(setCatalog).catch(() => {
      if (!controller.signal.aborted) setCatalogError(true);
    });
    return () => controller.abort();
  }, [manual, catalog]);
  useEffect(() => {
    if (stage > 0) stageTitle.current?.focus();
  }, [stage]);
  useEffect(() => {
    if (!busy || stage !== 0) return;
    const guard = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = ''; };
    window.addEventListener('beforeunload', guard);
    return () => window.removeEventListener('beforeunload', guard);
  }, [busy, stage]);

  const run = async (action: () => Promise<void>) => {
    setBusy(true); setError('');
    onBusyChange?.(true);
    try {
      await action();
    } catch (e) {
      setError(e instanceof DOMException ? 'USB or download was interrupted. Check the connection and try again.'
        : e instanceof Error ? e.message : 'The operation did not finish. Try again.');
    } finally {
      setBusy(false);
      onBusyChange?.(false);
    }
  };

  const connectConsole = async () => {
    if (!serial) return;
    const selected = await serial.requestPort();
    const expectedRevision = revision || Object.values(catalog ?? {})[0]?.revision;
    if (!expectedRevision) throw new Error('The DEV firmware catalog is required for guided setup.');
    const key = await withMcrsConsole(selected, async command => {
      await checkDevFirmware(command, expectedRevision);
      if (publicKey) {
        await checkDevice(command, publicKey);
        return publicKey;
      }
      return readPublicKey(command);
    });
    port.current = selected;
    setPublicKey(key);
    setRevision(expectedRevision);
    if (stage === 0) setStage(1);
  };
  const connect = () => run(connectConsole);

  const startFlash = (event: FormEvent) => {
    event.preventDefault();
    if (!serial || !confirmed || !board || !firmware) return;
    void run(async () => {
      setProgress(null);
      const selected = await serial.requestPort();
      const data = await loadFirmware(board, firmware);
      const { flashMcrs } = await import('./espFlasher.js');
      setProgress(0);
      await flashMcrs(selected, board, data, setProgress);
      setRevision(firmware.revision);
      setStage(1);
    });
  };

  const submitSettings = (event: FormEvent) => {
    event.preventDefault();
    const connected = port.current;
    if (!connected) return;
    void run(async () => {
      await withMcrsConsole(connected, command => writeRepeaterSettings(command, publicKey, settings));
      setSettings(current => ({ ...current, wifiPassword: '', adminPassword: '', confirmPassword: '' }));
      setStage(2);
    });
  };

  const checkWifi = () => run(async () => {
    const connected = port.current;
    if (!connected) throw new Error('Reconnect the original repeater over USB.');
    const ready = await withMcrsConsole(connected, async command => {
      await checkDevice(command, publicKey);
      return readWifiStatus(command, settings.ssid);
    });
    if (!ready) throw new Error('Wi-Fi has no IP address yet. Wait a few seconds and check again, or review the Wi-Fi settings.');
    setSettings(current => ({ ...emptySettings, iata: current.iata }));
    setStage(3);
  });

  const update = (key: keyof RepeaterSettings, value: string) =>
    setSettings(current => ({ ...current, [key]: key === 'iata' ? value.toUpperCase() : value }));

  return <div className={owner ? 'mcrs-page mcrs-owner' : 'site-content mcrs-page'}>
    {owner ? <p>Setting up a new repeater for <strong>{owner}</strong>.</p> : <>
    <SitePageHeader title="Become an observer" subtitle="Radio setup" />
    <header className="mcrs-header">
      <div>
        <h2>{manual?'Manual registration':'Become an observer'}</h2>
        <p>{manual?'Already running a repeater or Linux bridge? Use its public key to request MQTT access.':'Set up a repeater over USB or register a configured observer for MQTT.'}</p>
      </div>
      <ExistingObserverNote />
    </header>
    <nav className="radio-mode" aria-label="Observer setup method">
      <Link to="/flash" preventScrollReset aria-current={!manual ? 'page' : undefined}><NavigationIcon name="flash"/>Flash a repeater</Link>
      <Link to="/flash?mode=manual" preventScrollReset aria-current={manual ? 'page' : undefined}
        aria-disabled={busy} onClick={event => { if (busy) event.preventDefault(); }}>
        <NavigationIcon name="register"/>Register observer
      </Link>
    </nav>
    </>}
    {manual ? <div className="radio-register">
      <div><ObserverRegistrationForm /></div>
      <aside>
        <h3>Before you start</h3>
        <p>Have your observer’s 64-character public key ready. Keep the private key on your device.</p>
        <p>For automatic signed reporting on a compatible MCRS repeater, <Link to="/flash?mode=register">register over USB</Link>.</p>
        <Link to="/docs#topic-4">Troubleshoot MQTT</Link>
      </aside>
    </div> : <>
      {!serial && <p className="mcrs-notice" role="status">USB setup needs a desktop browser with Web Serial, such as Chrome or Edge. You can use manual enrollment if your observer is already configured.</p>}
      <ol className="mcrs-steps" aria-label="Repeater setup progress">
        {stages.map((label, index) => <li key={label} data-complete={index < stage || undefined} aria-current={index === stage ? 'step' : undefined}>
          {owner && index === 3 ? 'Link repeater' : label}
        </li>)}
      </ol>
      <section className="mcrs-panel" aria-labelledby="mcrs-stage-title">
        <h2 id="mcrs-stage-title" ref={stageTitle} tabIndex={-1}>
          {['Choose your board', 'Configure the repeater', 'Confirm Wi-Fi connectivity', owner ? 'Verify this repeater' : 'Register your observer'][stage]}
        </h2>

        {stage === 0 && <>
          <form className="mcrs-fields mcrs-board" onSubmit={startFlash}>
            <p>Connect an 868 MHz Heltec board with a USB data cable and attach its antenna. Check the model printed on the board before flashing.</p>
            {catalogError && <p role="status">DEV firmware is unavailable right now. Reload to retry or use manual enrollment for an existing observer.</p>}
            {!catalog && !catalogError && <p role="status">Checking available firmware…</p>}
            <label htmlFor="mcrs-board">Board model</label>
            <select id="mcrs-board" required value={boardId} disabled={busy || !catalog} onChange={event => {
              setBoardId(event.target.value); setConfirmed(false); setProgress(null); setError('');
            }}>
              <option value="">Choose your board</option>
              {boards.filter(item => catalog?.[item.id]).map(item => <option key={item.id} value={item.id}>{item.name}</option>)}
            </select>
            <section className="mcrs-details mcrs-usb-help">
              <h3>USB connection help</h3>
              <p>Close other serial tools. If the bootloader does not respond, hold PRG, tap RST and release PRG.
                Choose the USB serial port again.</p>
              <p>LoRa boards without Wi-Fi need a separate observer bridge.</p>
            </section>
            {firmware && <>
              <p className="mcrs-help">DEV firmware <code>{firmware.revision.slice(0, 12)}</code> combines MCRS USB enrollment and verified MQTT TLS.</p>
              <label className="mcrs-confirm">
                <input type="checkbox" required checked={confirmed} disabled={busy} onChange={event => setConfirmed(event.target.checked)} />
                <span>I have selected the correct board and backed up any existing repeater identity and settings. Flashing can replace them.</span>
              </label>
            </>}
            <div className="mcrs-actions">
              <button className="site-btn site-btn--primary" disabled={busy || !serial || !firmware || !confirmed}>Flash MCRS</button>
              <button type="button" className="site-btn site-btn--ghost" disabled={busy || !serial || !Object.keys(catalog ?? {}).length} onClick={connect}>Configure existing DEV MCRS</button>
            </div>
            {progress !== null && <div className="mcrs-progress">
              <label htmlFor="mcrs-write-progress">Firmware write and verification ({progress}%)</label>
              <progress id="mcrs-write-progress" value={progress} max={100} />
            </div>}
          </form>
        </>}

        {stage === 1 && <>
          {!publicKey ? <>
            <p role="status">Firmware written and verified. If the repeater stays in bootloader mode, tap RST before connecting its console.</p>
            <button className="site-btn site-btn--primary" disabled={busy} onClick={connect}>Connect repeater console</button>
          </> : <form className="mcrs-fields mcrs-fields--settings" onSubmit={submitSettings} autoComplete="off">
            <p>These settings go directly to the repeater over USB. UK Mesh receives your public key, username and signature during enrollment.</p>
            <fieldset disabled={busy}>
              <legend>Wi-Fi</legend>
              <label>Wi-Fi network name
                <input required value={settings.ssid} onChange={event => update('ssid', event.target.value)} aria-describedby="mcrs-wifi-help" />
              </label>
              <p id="mcrs-wifi-help" className="mcrs-help">Choose a 2.4 GHz WPA network with internet access.</p>
              <label>Wi-Fi password<input required type="password" value={settings.wifiPassword} minLength={8} maxLength={63} autoComplete="off" onChange={event => update('wifiPassword', event.target.value)} /></label>
            </fieldset>
            <fieldset disabled={busy}>
              <legend>Repeater identity</legend>
              <label>Repeater name<input required value={settings.name} maxLength={31} onChange={event => update('name', event.target.value)} /></label>
              <div className="mcrs-pair">
                <label>Repeater admin password<input required type="password" value={settings.adminPassword} minLength={8} maxLength={64} autoComplete="new-password" onChange={event => update('adminPassword', event.target.value)} /></label>
                <label>Confirm admin password<input required type="password" value={settings.confirmPassword} minLength={8} maxLength={64} autoComplete="new-password" onChange={event => update('confirmPassword', event.target.value)} /></label>
              </div>
              <p className="mcrs-help">MCRS allows guest telemetry without a guest password. The admin password protects remote configuration.</p>
            </fieldset>
            <fieldset disabled={busy}>
              <legend>Radio and regions</legend>
              <dl className="mcrs-profile">
                <dt>EU/UK Narrow</dt><dd>869.618 MHz · 62.5 kHz · SF8 · CR 4/8 · 14 dBm · 10% duty cycle</dd>
              </dl>
              <label>MeshCore region (optional)<input value={settings.region} maxLength={30} autoCapitalize="none" spellCheck={false}
                aria-describedby="mcrs-region-help" onChange={event => update('region', event.target.value)} /></label>
              <p id="mcrs-region-help" className="mcrs-help">Use the scope agreed by your local mesh. This enables forwarding in that scope and sets it as your default advert region.</p>
              <label>MQTT IATA area code<input required value={settings.iata} maxLength={3} pattern="[A-Z]{3}" spellCheck={false}
                aria-describedby="mcrs-iata-help" onChange={event => update('iata', event.target.value)} /></label>
              <p id="mcrs-iata-help" className="mcrs-help">Use a three-letter location code for your MQTT topic, such as NCL.</p>
            </fieldset>
            <details className="mcrs-details"><summary>Optional public owner note and location</summary>
              <p>MeshCore can broadcast these fields. Enter them only if you want them to be public.</p>
              <fieldset disabled={busy}>
                <label>Public owner note<input value={settings.ownerInfo} maxLength={119} onChange={event => update('ownerInfo', event.target.value)} /></label>
                <div className="mcrs-pair">
                  <label>Public latitude<input value={settings.latitude} inputMode="decimal" maxLength={11} onChange={event => update('latitude', event.target.value)} /></label>
                  <label>Public longitude<input value={settings.longitude} inputMode="decimal" maxLength={11} onChange={event => update('longitude', event.target.value)} /></label>
                </div>
              </fieldset>
            </details>
            <button className="site-btn site-btn--primary" disabled={busy}>Save settings and reboot</button>
          </form>}
        </>}

        {stage === 2 && <>
          <p>Wait for the repeater to reboot. Check Wi-Fi after it has had a few seconds to join the network.</p>
          <div className="mcrs-actions">
            <button className="site-btn site-btn--primary" disabled={busy} onClick={checkWifi}>Check Wi-Fi</button>
            <button className="site-btn site-btn--ghost" disabled={busy} onClick={connect}>Reconnect USB</button>
            <button className="site-btn site-btn--ghost" disabled={busy} onClick={() => { setError(''); setStage(1); }}>Edit settings</button>
          </div>
        </>}

        {stage === 3 && <>
          <p>Wi-Fi connected. Keep the USB cable plugged in while the repeater proves its identity and receives its MQTT settings.</p>
          <Registration ownerUsername={owner} onReturnToOwner={onReturnToOwner} device={{
            publicKey,
            reconnect: connectConsole,
            sign: digest => withMcrsConsole(port.current!, async command => {
              await checkDevFirmware(command, revision);
              return signChallenge(command, publicKey, digest);
            }),
            applyMqtt: (username, password) => withMcrsConsole(port.current!, async command => {
              await checkDevFirmware(command, revision);
              await writeMqttSettings(command, publicKey, settings.iata, username, password);
            }),
          }} />
        </>}
        {busy && (progress === null || stage !== 0) && <p role="status">Working with the repeater…</p>}
        {error && <p className="mcrs-error" role="alert">{error}</p>}
      </section>
    </>}
  </div>;
}
