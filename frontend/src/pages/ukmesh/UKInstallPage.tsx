import { SitePageHeader } from '../shared/SitePageHeader.js';
import '../docs-pages.css';
import React, { useEffect, useState } from 'react';
import { Link, useLocation } from 'react-router';
import { ObserverRegistrationForm } from '../../components/ObserverRegistrationForm.js';
import { hasGuidedFlasher } from '../../features/mcrs/guidedEnabled.js';
import { getCurrentSite, hasMcrsFlasher } from '../../config/site.js';

const HARDWARE = [
  { id: 'v4', name: 'Heltec WiFi LoRa 32 V4', detail: 'ESP32-S3 · 868 MHz · OLED · USB-C · Li-Po', usb: 'USB-C', boot: 'Hold PRG while tapping RST if Web Serial cannot find the board.' },
  { id: 'v3', name: 'Heltec WiFi LoRa 32 V3', detail: 'ESP32 · 868 MHz · OLED · USB-C', usb: 'USB-C', boot: 'Hold PRG while connecting USB to enter the ROM bootloader.' },
  { id: 't3s3', name: 'LILYGO T3S3', detail: 'ESP32-S3 · 868 MHz · E-Paper optional', usb: 'USB-C', boot: 'Hold BOOT, tap RESET, then release BOOT.' },
  { id: 't114', name: 'Heltec Mesh Node T114', detail: 'nRF52840 · 868 MHz · Ultra-compact', usb: 'USB-C', boot: 'Double-tap RESET to expose the UF2 boot drive.' },
] as const;

export const UKInstallPage: React.FC = () => {
  const [hardwareId, setHardwareId] = useState<(typeof HARDWARE)[number]['id']>('v4');
  const { hash } = useLocation();
  useEffect(() => {
    if (hash) document.getElementById(hash.slice(1))?.scrollIntoView();
  }, [hash]);
  const { mqttEnrollmentUrl, mqttEnrollmentTopic } = getCurrentSite();
  const broker = new URL(mqttEnrollmentUrl);
  const hardware = HARDWARE.find((entry) => entry.id === hardwareId)!;
  return (
  <>

    <div className="site-content site-prose mesh-width install-page setup-field">

      <SitePageHeader title="Install MeshCore" subtitle="Radio setup" />
      <header className="install-page__intro">
        <h2 className="mesh-title">Set up your radio</h2>
        <p>Get a handheld on air, connect an observer to UK Mesh, or check what your existing radio is reporting.</p>
        <nav aria-label="Setup guides" className="install-page__guides">
          <a href="#companion-radio"><strong>Set up a companion radio</strong><span>Install firmware and match your local radio profile.</span></a>
          <a href="#mqtt-observer"><strong>Connect an MQTT observer</strong><span>Find broker settings and enrollment steps.</span></a>
          {hasMcrsFlasher() && <Link to="/flash"><strong>Flash a repeater</strong><span>Install MCRS, connect Wi-Fi and register over USB.</span></Link>}
          <Link to="/health-check"><strong>Troubleshoot a connection</strong><span>Find out which observers heard your radio.</span></Link>
        </nav>
      </header>

      <div className="install-page__workflows">
        <section className="prose-section install-page__companion" id="companion-radio" aria-labelledby="companion-radio-title">
          <h2 id="companion-radio-title">Companion radio</h2>
          <section className="prose-section">
            <h3 className="install-page__heading">
              <span className="prose-step">1</span>
              What you need
            </h3>
            <p>
              A companion node is a handheld or portable device you use to send and receive messages on the mesh.
              Select your board for its USB connection and boot instructions.
            </p>

            <div className="hw-cards">
              {HARDWARE.map((entry) => <button
                type="button"
                key={entry.id}
                className={`hw-card${entry.id === hardwareId ? ' hw-card--selected' : ''}${entry.id === 'v4' ? ' hw-card--recommended' : ''}`}
                aria-pressed={entry.id === hardwareId}
                onClick={() => setHardwareId(entry.id)}
              >
                {entry.id === 'v4' && <div className="hw-card__badge">Recommended</div>}
                <div className="hw-card__name">{entry.name}</div>
                <div className="hw-card__detail">{entry.detail}</div>
              </button>)}
            </div>
            <div className="prose-note" role="status">
              <strong>{hardware.name}:</strong> use a {hardware.usb} data cable. {hardware.boot}
            </div>

            <p className="prose-note">
              <strong>You will also need:</strong> a USB cable to match your board (USB-C for V4/V3), a
              phone to run the MeshCore companion app, and optionally a 3.7 V Li-Po battery to run the board untethered.
            </p>
          </section>

          <section className="prose-section">
            <h3 className="install-page__heading">
              <span className="prose-step">2</span>
              Flash the firmware
            </h3>
            <p>
              Everything is done in the browser, no software to install. You need Chrome or Edge (Web Serial API required).
            </p>
            <ol className="prose-steps">
              <li>
                Connect your board to your PC via USB and open the{' '}
                <a href="https://flasher.meshcore.io/" target="_blank" rel="noopener noreferrer">
                  MeshCore web flasher
                </a>.
              </li>
              <li>
                Select <strong>{hardware.name}</strong> from the hardware dropdown, then select{' '}
                <strong>Companion Radio (Bluetooth)</strong> as the firmware type.
              </li>
              <li>
                Click <strong>Enter DFU Mode</strong>, then <strong>Erase Flash</strong>, then <strong>Flash</strong>.
                The flash takes about 30 seconds.
              </li>
              <li>
                Once complete, your board will reboot and show the MeshCore splash screen on its OLED (if it has one).
              </li>
            </ol>
            <p className="prose-note">
              If your board does not appear in the port list, follow the boot instructions for the board you selected above.
            </p>
          </section>

          <section className="prose-section">
            <h3 className="install-page__heading">
              <span className="prose-step">3</span>
              Configure your node
            </h3>
            <p>
              Install the <strong>MeshCore</strong> companion app on your phone. Official clients are
              available on Android (Google Play) and iOS (App Store).
            </p>
            <ol className="prose-steps">
              <li>
                Open the MeshCore app and tap <strong>Add device</strong>. Your node will appear in the
                Bluetooth scan.
              </li>
              <li>
                Set a <strong>node name</strong>. Your callsign, name, or location works well.
              </li>
              <li>
                Set the <strong>device role</strong> to <em>Client</em> for a handheld companion node.
              </li>
              <li>
                Ask your local mesh group which radio profile they use.
                {' '}<Link to="/docs#topic-1">Check the radio settings</Link> against theirs before transmitting.
              </li>
              <li>
                Choose the channel agreed with your group.
              </li>
              <li>
                Decide whether to share a location before announcing your radio.
              </li>
            </ol>
          </section>

          <section className="prose-section">
            <h3 className="install-page__heading">
              <span className="prose-step">4</span>
              Get on the network
            </h3>
            <p>
              Send a short message to someone nearby and ask for a reply.
              If the app reports a repeat, your radio heard a relay.
              A reply confirms that messages travelled in both directions.
            </p>
            <p>
              Check the{' '}
              <a href="/live-map">live map</a>{' '}
              to see if your node appears. You can ask for help on the MeshCore Discord.
            </p>
            <a
              href="https://meshcore.gg/"
              target="_blank"
              rel="noopener noreferrer"
              className="site-btn site-btn--primary"
            >
              Join us on Discord →
            </a>
          </section>
        </section>

        <section className="prose-section" id="mqtt-observer" aria-labelledby="mqtt-observer-title">
          <h2 id="mqtt-observer-title">Add an MQTT observer</h2>
          {hasGuidedFlasher() && <>
            <p>
              For an MCRS repeater, <Link to="/flash">set up a new radio</Link> or{' '}
              <Link to="/flash?mode=register">register a compatible repeater</Link> over USB.
              The guide configures signed reporting in slot 1. Keep the owner password for the portal.
            </p>
            <h3>Linux bridges and manual registration</h3>
          </>}
          <p>
            If you want your repeater or room server to feed the public dashboards, run an observer bridge on a Linux host
            connected to the node over USB. The bridge publishes what the node hears to the shared UK Mesh broker.
          </p>
          <div className="prose-note">
            Start with {hasMcrsFlasher() ? <Link to="/flash?mode=manual">Get MQTT access for a Linux bridge</Link>
              : <a href="#mqtt-registration">Get MQTT access</a>} to register your observer.
          </div>
          <div className="code-block" tabIndex={0} aria-label="Observer configuration example">
            <pre>{'curl -fsSL https://raw.githubusercontent.com/Cisien/meshcoretomqtt/main/install.sh | bash'}</pre>
          </div>
          <p>
            During setup, enable packet logging, choose the correct IATA code for your location, and add one extra broker with:
          </p>
          <div className="code-block" tabIndex={0} aria-label="Observer service command example">
            <pre>{`Server hostname/IP: ${broker.hostname}
Port [1883]: ${broker.port || '443'}
Use WebSockets transport? [y/N]: y
Use TLS/SSL encryption? [y/N]: y
Verify TLS certificates? [Y/n]: y
Choose authentication method [1-3] [1]: 1
Username: <your username>
Password: <your password>`}</pre>
          </div>
          <p className="prose-note">Broker URL <code>{mqttEnrollmentUrl}</code></p>
          <div className="code-block" tabIndex={0} aria-label="Observer verification command example">
            <pre>{mqttEnrollmentTopic}</pre>
          </div>
          <div className="prose-note">
            {hasMcrsFlasher() ? <>
              <strong>Use your repeater’s Wi-Fi.</strong> The <Link to="/flash">MCRS flasher</Link> installs firmware with built-in MQTT and guides you through setup and registration.
            </> : <>
              <strong>Alternative: no Raspberry Pi?</strong> Use the{' '}
              <a href="https://flasher.ukmesh.com" target="_blank" rel="noopener noreferrer">Flasher ↗</a>{' '}
              to flash a firmware build with the MQTT bridge built in directly to your repeater node — no separate Linux device needed.
            </>}
          </div>
          {hasGuidedFlasher() ? <>
            <h3>Topic settings for password-based observers</h3>
            <p>Skip these manual settings if you used the USB guide. It has already set the topic and device authentication.</p>
          </> : <h3>Firmware MQTT settings: change the default topic root</h3>}
          <p>
            The firmware default <code>meshcore</code> is incomplete for this broker. Your MQTT login may succeed
            while the broker denies every publish, leaving the device invisible on the dashboard.
            In the flasher, read the device settings and select the broker slot for <code>{broker.hostname}</code>.
            Set <strong>IATA</strong> to your location code and <strong>Topic root</strong> to:
          </p>
          <div className="code-block" tabIndex={0} aria-label="Firmware MQTT topic root">
            <pre>{mqttEnrollmentTopic}</pre>
          </div>
          <p>
            Keep the braces: the firmware inserts your configured IATA and full node public key.
            Apply the settings, read them back, and check that MQTT reconnects. For broker slot 1,
            the equivalent serial commands are below; replace <code>NCL</code> with your location code
            and use the correct slot number if your UK Mesh broker is elsewhere.
          </p>
          <div className="code-block" tabIndex={0} aria-label="Firmware MQTT topic root repair commands">
            <pre>{`set mqtt.1.iata NCL
set mqtt.1.topic.root ${mqttEnrollmentTopic}
get mqtt.1.iata
get mqtt.1.topic.root`}</pre>
          </div>
          <p>
            Sign in to the <a href="/login">owner dashboard</a> with your MQTT credentials to see recent
            default-root denials. If the full topic is still denied or no linked node appears,
            send <strong>sudogadget</strong> your MQTT username, full 64-character public key and IATA code
            so the owner grant can be checked. Keep passwords and private keys private.
            A successful MQTT connection alone does not prove that publishing or owner linking works.
          </p>
          <h3 id="mqtt-registration">Register your observer</h3>
          {hasMcrsFlasher() ? <>
            <p>Flash MCRS, configure Wi-Fi and register your repeater over USB.</p>
            <p>
              <Link to="/flash" className="site-btn site-btn--primary">Open the MCRS flasher</Link>{' '}
              <Link to="/flash?mode=manual" className="site-btn site-btn--ghost">Request manual registration</Link>
            </p>
          </> : <ObserverRegistrationForm />}
        </section>
      </div>

    </div>
  </>
  );
};
