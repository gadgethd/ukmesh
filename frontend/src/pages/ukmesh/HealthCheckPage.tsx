import { useEffect, useState, type FormEvent } from 'react';
import { useSearchParams } from 'react-router';
import { useVisibilityPoll } from '../../hooks/useVisibilityPoll.js';
import { ApiResponseError, fetchJson } from '../../utils/api.js';
import { HealthCheckVerification } from './HealthCheckVerification.js';
import './health-check.css';

type Observer = { key: string; label: string; region?: string; seen?: boolean };
type HealthConfig = {
  testChannel: { name: string; configured: boolean };
  observerDirectory: Observer[];
  defaultObserverKeys: string[];
  availableRegions: string[];
  turnstile: { enabled: boolean; verified: boolean; siteKey: string };
};
type Check = {
  id: string;
  code: string;
  expiresAt: number;
  status: string;
  observedCount: number;
  expectedObservers: Observer[];
  receipts: { observerKey: string; observerLabel: string; rssi: number | null; snr: number | null }[];
};

const api = '/api/health-check/';
const keyPattern = /^[a-f\d]{64}$/i;
const checkPattern = /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i;
const limits = { maxBytes: 2 * 1024 * 1024, timeoutMs: 8_000 };

function HealthCheckResults({ check, stale }: { check: Check; stale: boolean }) {
  const matched = new Map(check.receipts.map(receipt => [receipt.observerKey, receipt]));
  const observers = new Map(check.expectedObservers.map(observer => [observer.key, observer.label]));
  for (const receipt of check.receipts) if (!observers.has(receipt.observerKey)) observers.set(receipt.observerKey, receipt.observerLabel);
  const ended = check.status === 'expired' || check.expiresAt <= Date.now();
  return <>
    <p role="status">{check.observedCount} of {observers.size} observers heard the test.</p>
    {stale && <p role="status">The results couldn’t be refreshed. Showing the last update.</p>}
    <p>{ended ? 'This test has ended.' : 'Results update automatically as observers report in.'}</p>
    <ul className="health-check__results">
      {[...observers].map(([key, label]) => {
        const receipt = matched.get(key);
        return <li key={key}><strong>{label}</strong><span>{receipt
          ? ['Heard', receipt.rssi === null ? '' : `${receipt.rssi} dBm`, receipt.snr === null ? '' : `SNR ${receipt.snr} dB`].filter(Boolean).join(' · ')
          : ended ? 'Not heard' : 'Waiting'}</span></li>;
      })}
    </ul>
  </>;
}

export default function HealthCheckPage() {
  const [params, setParams] = useSearchParams();
  const [config, setConfig] = useState<HealthConfig>();
  const [bootstrapError, setBootstrapError] = useState(false);
  const [attempt, setAttempt] = useState(0);
  const [region, setRegion] = useState(params.get('region') ?? '');
  const [picked, setPicked] = useState<string[]>();
  const [check, setCheck] = useState<Check>();
  const [creating, setCreating] = useState(false);
  const [createError, setCreateError] = useState('');
  const [resultError, setResultError] = useState(false);
  const [missingCheck, setMissingCheck] = useState('');
  const requestedCheck = params.get('check') ?? '';
  const checkId = checkPattern.test(requestedCheck) ? requestedCheck : '';
  const requestedNode = (params.get('node') ?? '').toLowerCase();
  const missing = Boolean(checkId) && missingCheck === checkId;

  useEffect(() => {
    const controller = new AbortController();
    fetchJson<HealthConfig>(api + 'bootstrap', { signal: controller.signal, cache: 'no-store' }, limits)
      .then(value => {
        if (!value?.testChannel || !value.turnstile || !Array.isArray(value.observerDirectory)
          || !Array.isArray(value.defaultObserverKeys) || !Array.isArray(value.availableRegions)) throw new Error('Invalid health check directory');
        if (!controller.signal.aborted) {
          setConfig(value);
          setBootstrapError(false);
        }
      }).catch(() => { if (!controller.signal.aborted) setBootstrapError(true); });
    return () => controller.abort();
  }, [attempt]);

  const activeCheck = check?.id === checkId ? check : undefined;
  const refreshResults = useVisibilityPoll(async signal => {
    const result = await fetchJson<Check>(api + 'sessions/' + checkId, { signal, cache: 'no-store' }, limits);
    if (result?.id !== checkId || !Array.isArray(result.expectedObservers) || !Array.isArray(result.receipts)) {
      throw new Error('Invalid test result');
    }
    if (!signal.aborted) {
      setCheck(result);
      setResultError(false);
      setMissingCheck('');
    }
  }, {
    scopeKey: checkId, intervalMs: 3_000, timeoutMs: limits.timeoutMs,
    enabled: Boolean(checkId) && !missing && activeCheck?.status !== 'expired',
    onError: error => {
      setResultError(true);
      if (error instanceof ApiResponseError && error.status === 404) setMissingCheck(checkId);
    },
  });

  const selectedRegion = config?.availableRegions.includes(region) ? region : '';
  const observers = config?.observerDirectory.filter(observer => !selectedRegion || observer.region === selectedRegion) ?? [];
  const requestedObserver = keyPattern.test(requestedNode)
    ? observers.find(observer => observer.key.toLowerCase() === requestedNode) : undefined;
  const defaultSelection = requestedObserver
    ? [requestedObserver.key] : selectedRegion ? observers.map(observer => observer.key) : config?.defaultObserverKeys ?? [];
  const selection = picked ?? defaultSelection;
  const needsVerification = config?.turnstile.enabled && !config.turnstile.verified;

  const createCheck = async (event: FormEvent) => {
    event.preventDefault();
    if (creating || !selection.length) return;
    setCreating(true);
    setCreateError('');
    try {
      const created = await fetchJson<Check>(api + 'sessions', {
        method: 'POST', cache: 'no-store', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ expectedObserverKeys: selection }),
      }, limits);
      if (!checkPattern.test(created?.id) || !Array.isArray(created.expectedObservers) || !Array.isArray(created.receipts)) {
        throw new Error('Invalid test result');
      }
      setMissingCheck('');
      setResultError(false);
      setCheck(created);
      setParams(previous => {
        const next = new URLSearchParams(previous);
        next.set('check', created.id);
        return next;
      });
    } catch (error) {
      if (error instanceof ApiResponseError && error.status === 403) setAttempt(value => value + 1);
      setCreateError(error instanceof ApiResponseError && error.status === 429
        ? 'Too many tests in a short time. Wait a minute and try again.'
        : 'The test couldn’t be started. Try again.');
    } finally {
      setCreating(false);
    }
  };

  return <div className="site-content health-check">
    <header className="site-workspace-title site-data-heading">
      <div><h1>Health Check</h1><p>Send a test code from your MeshCore radio to see which observers hear it.</p></div>
    </header>
    <div className="health-check__workspace">
      <section aria-labelledby="health-observers">
        <h2 id="health-observers">Observers</h2>
        {!config && !bootstrapError && <p role="status">Loading observers…</p>}
        {bootstrapError && <p role="alert">Observer selection is unavailable. <button type="button" className="site-btn site-btn--ghost" onClick={() => setAttempt(value => value + 1)}>Retry</button></p>}
        {config && <form onSubmit={createCheck}>
          <label htmlFor="health-region">Region</label>
          <select id="health-region" className="site-select" value={selectedRegion} onChange={event => { setRegion(event.target.value); setPicked(undefined); }}>
            <option value="">All regions</option>
            {config.availableRegions.map(name => <option key={name}>{name}</option>)}
          </select>
          <details>
            <summary>Choose observers ({selection.length} selected)</summary>
            <ul className="health-check__observers">
              {observers.map(observer => <li key={observer.key}><label>
                <input type="checkbox" checked={selection.includes(observer.key)} onChange={event => setPicked(event.target.checked
                  ? [...selection, observer.key] : selection.filter(key => key !== observer.key))} />{observer.label}
              </label></li>)}
            </ul>
          </details>
          {!config.testChannel.configured && <p role="status">The test channel is unavailable.</p>}
          {needsVerification && <HealthCheckVerification siteKey={config.turnstile.siteKey} onVerified={() => setAttempt(value => value + 1)} />}
          {createError && <p role="alert">{createError}</p>}
          <button className="site-btn site-btn--primary" disabled={creating || needsVerification || !config.testChannel.configured || !selection.length}>
            {creating ? 'Generating…' : 'Generate test code'}
          </button>
        </form>}
      </section>
      <section aria-labelledby="health-results">
        <h2 id="health-results">Test results</h2>
        {!requestedCheck && <p>Choose your observers and generate a test code to get started.</p>}
        {requestedCheck && !checkId && <p role="alert">This test link is invalid.</p>}
        {checkId && !activeCheck && !resultError && <p role="status">Loading test results…</p>}
        {missing && <p role="status">This test has expired or no longer exists.</p>}
        {resultError && !missing && !activeCheck && <p role="alert">Results are unavailable. <button type="button" className="site-btn site-btn--ghost" onClick={refreshResults}>Retry</button></p>}
        {activeCheck && !missing && <>
          {config && <p>Send <code className="health-check__code">{activeCheck.code}</code> on <strong>#{config.testChannel.name}</strong>.</p>}
          <HealthCheckResults check={activeCheck} stale={resultError} />
        </>}
      </section>
    </div>
  </div>;
}
