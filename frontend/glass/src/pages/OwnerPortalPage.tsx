import { SitePageHeader } from './shared/SitePageHeader.js';
import { hasMcrsFlasher, observerRegistrationLink } from '../config/site.js';
import './docs-pages.css';
import './owner-portal.css';
import './radio-journey.css';
import { NavigationIcon } from './shared/SiteNavigation.js';
import React from 'react';
import { Link, useSearchParams } from 'react-router';
import { LoadingIndicator } from '../components/LoadingIndicator.js';
import { OwnerLoginSection, OwnerPacketSharingSection, OwnerPublicFeedSection } from '../components/owner/OwnerPortalSections.js';
import { useRuntimeFeatures } from '../config/runtimeFeatures.js';
import { useOwnerSession } from '../features/owner/useOwnerSession.js';
import { useOwnerSharing } from '../features/owner/useOwnerSharing.js';
import { useOwnerLive } from '../features/owner/useOwnerLive.js';
import { fetchJson } from '../utils/api.js';
import { activeRepeater, fetchOwnerCsrfToken, type OwnerNode, PACKET_LABELS, ROUTE_LABELS, cleanPacketBody, fmtTs, formatCompactTs, formatPathLoss,
  isPacketSharingOwner, linkBadge, nodeRoleLabel, type LivePeer } from '../features/owner/model.js';
import { LastHopStrengthChart, TELEMETRY_SERIES, TelemetryMiniChart, TelemetryStatCard,
  TrendBars, formatUptime } from './owner/OwnerPortalCharts.js';
import { OwnerMapView } from './owner/OwnerMapView.js';
import { OwnerPanel, OwnerPanelState } from './owner/OwnerPanelState.js';
import { OwnerHeardNeighbors } from './owner/OwnerHeardNeighbors.js';
import { OwnerSummary } from './owner/OwnerSummary.js';
import { OwnerStatusFields } from './owner/OwnerStatusFields.js';

const LinkExistingRepeater = import.meta.env.DEV || import.meta.env.VITE_BUILD_TARGET === 'dev-website'
  ? React.lazy(() => import('../features/mcrs/LinkExistingRepeater.js').then(module => ({ default: module.LinkExistingRepeater })))
  : null;

// The preview is a separate component. No session, polling or sharing hooks
// are mounted for this route, even if the browser has an owner cookie.
const Preview = (import.meta.env.DEV || import.meta.env.VITE_BUILD_TARGET === 'dev-website')
  ? React.lazy(() => import('./owner/OwnerPreview.js')) : null;

export const OwnerPortalPage: React.FC = () => {
  const [params] = useSearchParams();
  if (Preview && params.get('view') === 'preview') {
    return <React.Suspense fallback={<LoadingIndicator label="Opening preview…" variant="block" />}>
      <Preview />
    </React.Suspense>;
  }
  return <OwnerAccount />;
};

function OwnerAccount() {
  const [params] = useSearchParams();
  const sectionLink = (id: string) => window.location.pathname + window.location.search + '#' + id;
  const canLinkRepeater = LinkExistingRepeater !== null && hasMcrsFlasher();
  const linkingRepeater = canLinkRepeater && params.get('view') === 'link-repeater';
  const { privacyGeneration } = useRuntimeFeatures();
  const session = useOwnerSession();
  const { mqttUsername, setMqttUsername, mqttPassword, setMqttPassword, loading, submitting, error,
    dashboard, selectedNodeId, setSelectedNodeId, ownerSessionKey, ownerSessionGeneration, handleLogin, handleLogout } = session;
  const { packetSharing, packetSharingLoading, packetSharingSaving, packetSharingError,
    packetSharingDestinationIds, packetSharingHasDraft, retryPacketSharing, changePacketSharingDestination, publicFeed, publicFeedLoading,
    publicFeedSaving, publicFeedError, publicFeedDraft, retryPublicFeed, savePublicFeed } = useOwnerSharing({
      hasDashboard: dashboard !== null, ownerSessionKey, ownerSessionGeneration, privacyGeneration, selectedNodeId, clearOwnerSession: session.clearOwnerSession });
  const { live, livePanelState, mapPoints, ownerCoord, mapPeers, strongestLink, viableLinkCount,
    latestTelemetry, compareNodeIds, setCompareNodeIds, toggleCompareNode, compareChartSeries,
    lastHopResult, lastHopViewScope, lastHopError, retryLastHop, lastHopStrength, lastHopWindow,
    setLastHopWindow } = useOwnerLive({ privacyGeneration, ownerSessionGeneration, dashboard, selectedNodeId,
      setSelectedNodeId, ownerSessionKey, clearOwnerSession: session.clearOwnerSession });

  const canCompare = (dashboard?.nodes.filter(node => !node.pending).length ?? 0) > 1;
  const selectedPending = dashboard?.nodes.some(node => node.node_id === selectedNodeId && node.pending);
  const now = Date.now();
  const nodes = dashboard?.nodes ?? [];
  const active = nodes.filter(node => activeRepeater(node, now));
  const inactive = nodes.filter(node => node.role === 2 && !node.pending && !activeRepeater(node, now));
  const other = nodes.filter(node => node.role !== 2 || node.pending);
  const [removing, setRemoving] = React.useState(false);
  const [removeError, setRemoveError] = React.useState('');
  const removal = React.useRef<AbortController | null>(null);
  React.useEffect(() => {
    setRemoving(false);
    setRemoveError('');
    return () => removal.current?.abort();
  }, [ownerSessionGeneration]);
  async function remove(node: OwnerNode) {
    if (removing || !window.confirm(
      `Remove ${node.name ?? 'this key'} from your account?\n\n${node.node_id}\n\n` +
      'This revokes MQTT publishing for this key when broker permissions update. Reconnecting alone will not restore access. Contact an operator to reauthorise it. ' +
      'Other linked keys and history remain. Removing your last key signs you out.'
    )) return;
    const controller = new AbortController();
    removal.current = controller;
    setRemoving(true);
    setRemoveError('');
    try {
      const csrf = await fetchOwnerCsrfToken();
      if (controller.signal.aborted) return;
      const result = await fetchJson<{ ok: boolean }>('/api/owner/remove-repeater', {
        method: 'POST', signal: controller.signal,
        headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf },
        body: JSON.stringify({ nodeId: node.node_id, confirm: true }),
      });
      if (!result.ok) throw new Error();
      if (!controller.signal.aborted) window.location.reload();
    } catch {
      if (!controller.signal.aborted) {
        setRemoving(false);
        setRemoveError('Could not confirm removal. Refresh to check linked keys before retrying.');
      }
    }
  }
  const card = (node: OwnerNode) => (
    <article
      key={node.canonicalId}
      className={`owner-node-identity${node.node_id === selectedNodeId ? ' owner-node-identity--selected' : ''}${compareNodeIds.includes(node.node_id) ? ' owner-node-identity--comparing' : ''}`}
      data-canonical-id={node.canonicalId}
    >
      {!node.pending && canCompare ? (
        <button
          type="button"
          className={`owner-node-identity__compare${compareNodeIds.includes(node.node_id) ? ' owner-node-identity__compare--active' : ''}`}
          aria-pressed={compareNodeIds.includes(node.node_id)}
          aria-label={`${compareNodeIds.includes(node.node_id) ? 'Remove' : 'Add'} ${node.name ?? 'this repeater'} ${compareNodeIds.includes(node.node_id) ? 'from' : 'to'} the RX strength comparison`}
          title={compareNodeIds.includes(node.node_id) ? 'Remove from comparison' : 'Add to comparison'}
          onClick={() => toggleCompareNode(node.node_id)}
        >
          {compareNodeIds.includes(node.node_id) ? '✓' : '+'}
        </button>
      ) : null}
      <div className="owner-node-identity__head">
        <button type="button" className="owner-node-identity__view"
          aria-label={`View ${node.name ?? 'unnamed node'}`}
          aria-pressed={node.node_id === selectedNodeId}
          onClick={() => {
            setSelectedNodeId(node.node_id);
            if (compareNodeIds.length > 1) setCompareNodeIds([node.node_id]);
          }}>
          {node.name ?? (node.pending ? 'New repeater' : 'Unnamed node')}
        </button>
        <span>{node.pending ? 'Awaiting first report' : activeRepeater(node, now) ? 'Active' : node.role === 2 ? 'Inactive' : nodeRoleLabel(node.role)}</span>
      </div>
      <div className="owner-key">
        <span>{node.last_seen ? 'Last seen ' + fmtTs(node.last_seen) : 'No reports'}</span>
        <button type="button" disabled={removing} onClick={() => void remove(node)}>Remove</button>
      </div>
      <details>
        <summary>{node.node_id.slice(0, 10)}… · {node.members.length} {node.members.length === 1 ? 'key' : 'keys'}</summary>
        <ul className="owner-node-identity__members" aria-label={`Member keys for ${node.name ?? node.canonicalId}`}>
          {node.members.map(member => <li key={member}><code>{member}</code></li>)}
        </ul>
      </details>
    </article>
  );
  const peerGroups: { label: string; peers: (LivePeer & { packets_7d?: number; best_hops?: number | null })[]; empty: string; description?: string }[] = [
    { label: 'Direct Senders', peers: live?.incomingPeers ?? [], empty: 'No direct sender nodes found in the last 24 hours.' },
    { label: 'Nodes That Heard This Repeater', peers: live?.heardBy ?? [], empty: 'No nodes have received packets from this node in the last 7 days.',
      description: 'Other nodes that received packets transmitted by this repeater (last 7d)' },
  ];

  return (
    <>
      <SitePageHeader title={dashboard ? 'Repeater owner dashboard' : 'Login'} subtitle="Owner portal" />
      <div
        className="site-content site-prose site-prose--wide owner-field"
      >
        {loading ? <LoadingIndicator label="Checking login session..." variant="block" /> : null}
        {!loading && !dashboard ? (
          <div className="radio-access">
            <div className="radio-access__info">
              <h2>Owner portal</h2>
              <p>Manage the repeaters linked to your MQTT account, compare signal strength and choose where to share packets.</p>
              <nav aria-label="Observer help">
                {hasMcrsFlasher() && <Link to="/flash?mode=manual"><NavigationIcon name="register"/>Register an observer</Link>}
                <Link to="/docs#topic-4"><NavigationIcon name="book"/>MQTT troubleshooting</Link>
                <Link to="/health-check"><NavigationIcon name="health"/>Check radio reception</Link>
              </nav>
            </div>
            <div className="owner-signin">
              <OwnerLoginSection username={mqttUsername} password={mqttPassword} submitting={submitting} error={error} onUsername={setMqttUsername} onPassword={setMqttPassword} onSubmit={handleLogin} />
              {Preview && <Link className="site-btn site-btn--ghost owner-preview-button" to="?view=preview">
                <NavigationIcon name="stats"/>Preview dashboard · read only
              </Link>}
            </div>
          </div>
        ) : null}

        {!loading && dashboard ? (
          <>
            <section className="prose-section owner-field__overview" id="owner-overview">
              <div className="owner-head">
                <div>
                  <h2 className="radio-owner-title">My repeaters</h2>
                  <p className="prose-note">Select a repeater for details. Use + to compare signals.</p>
                </div>
                <div className="owner-head__actions">
                  {canLinkRepeater && !linkingRepeater && <Link className="site-btn site-btn--primary" to="?view=link-repeater">Link a repeater</Link>}
                  <Link className="site-btn site-btn--ghost" to={observerRegistrationLink()}>{hasMcrsFlasher() ? 'Flash MCRS' : 'Add an observer'}</Link>
                  <Link className="site-btn site-btn--ghost" to="/health-check">Open Health Check</Link>
                  <button type="button" className="site-btn site-btn--ghost" onClick={handleLogout}>Logout</button>
                </div>
              </div>
              {linkingRepeater && LinkExistingRepeater && (
                <React.Suspense fallback={<LoadingIndicator label="Loading repeater linking..." variant="block" />}>
                  <LinkExistingRepeater key={ownerSessionGeneration} onReturnToOwner={session.refreshOwnerSession} />
                </React.Suspense>
              )}
              <nav className="owner-field__sections" aria-label="Owner portal sections">
                <a href={sectionLink('owner-overview')}>Overview</a>
                {!selectedPending && <a href={sectionLink('owner-links')}>Telemetry and links</a>}
                {!selectedPending && <a href={sectionLink('owner-activity')}>Packet activity</a>}
                <a href={sectionLink('owner-access')}>Access and sharing</a>
              </nav>
              {dashboard.mqttDiagnostic ? (
                <div className="prose-note" role="status">
                  <strong>Recent MQTT publish denial</strong>
                  <p>{dashboard.mqttDiagnostic.message}</p>
                  <p>Last observed: {fmtTs(dashboard.mqttDiagnostic.observedAt)}. This warning expires 15 minutes after the last denial.</p>
                  <Link to="/docs#topic-4">MQTT troubleshooting</Link>
                </div>
              ) : null}
              <div role="group" aria-label="Owned repeater identities">
                <h2>Active · last 14 days ({active.length})</h2>
                {active.length > 0 && <div className="owner-node-identities">{active.map(card)}</div>}
                {inactive.length > 0 && <details open={!active.length}>
                  <summary>Inactive repeaters ({inactive.length})</summary>
                  <div className="owner-node-identities">{inactive.map(card)}</div>
                </details>}
                {other.length > 0 && <details open={other.some(node => node.pending)}>
                  <summary>Other devices and pending keys ({other.length})</summary>
                  <div className="owner-node-identities">{other.map(card)}</div>
                </details>}
              </div>
              {removeError && <p role="alert">{removeError}</p>}
              {selectedPending ? <p className="prose-note">This repeater is linked to your account. Telemetry will appear when it sends its first report.</p> :
              <OwnerPanelState label="Live summary" {...livePanelState}>
              <OwnerSummary metrics={[
                  [nodeRoleLabel(live?.ownerNode.role ?? null), live?.ownerNode.name ?? 'Unnamed'],
                  ['Last Seen', fmtTs(live?.ownerNode.last_seen ?? null)],
                  ['Network', live?.ownerNode.network ?? '-'], ['IATA', live?.ownerNode.iata ?? '-'],
                  ['Adverts', live?.ownerNode.advert_count ?? 0],
                  ['Direct Senders (24h)', live?.incomingPeers.length ?? 0], ['Viable Links', viableLinkCount],
                  ['Strongest Link', strongestLink?.peer_name ?? '-'], ['Best Path Loss', formatPathLoss(strongestLink?.itm_path_loss_db ?? null)],
                  ['Adverts (24h)', (live?.advertTrend24h ?? []).reduce((sum, point) => sum + point.adverts, 0)],
                  ['Packets Sent (24h)', live?.packetsSent24h ?? 0], ['Packets Received (24h)', live?.packetsReceived24h ?? 0],
              ]} />
              </OwnerPanelState>}
            </section>

            {!selectedPending && <>
            <section className="owner-panel owner-telemetry-panel" id="owner-links">
              <div className="owner-panel__head">
                <div>
                  <h2>Node Telemetry</h2>
                  <p className="prose-note">Battery level and rolling radio utilisation from MQTT status samples over the last 24 hours.</p>
                </div>
              </div>
              <div className="owner-telemetry-strip">
                <OwnerPanelState label="Node telemetry" {...livePanelState}>
                {TELEMETRY_SERIES.map((series) => (
                  <TelemetryMiniChart
                    key={series.key}
                    title={series.title}
                    stroke={series.stroke}
                    suffix={series.suffix}
                    points={live?.telemetry24h ?? []}
                    metric={series.key}
                    meta={series.meta}
                  />
                ))}
                <TelemetryStatCard
                  title="Uptime"
                  value={formatUptime(latestTelemetry?.uptimeSecs ?? null)}
                  meta={latestTelemetry?.uptimeSecs == null ? 'No telemetry yet' : `${latestTelemetry.uptimeSecs}s reported`}
                />
                </OwnerPanelState>
                <OwnerPanelState label="RX strength" hasData={lastHopResult?.scope === lastHopViewScope} error={lastHopError} onRetry={retryLastHop}>
                <LastHopStrengthChart nodeId={selectedNodeId} points={lastHopStrength} timeWindow={lastHopWindow} onTimeWindowChange={setLastHopWindow} isPassiveRepeater={live !== null && (live.incomingPeers.length === 0 && live.recentPackets.length === 0 && live.heardBy.length > 0)} compareSeries={compareChartSeries} />
                </OwnerPanelState>
              </div>
            </section>

            <section className="owner-panel owner-status-panel">
              <div className="owner-panel__head">
                <div>
                  <h2>Node status</h2>
                  <p className="prose-note">Latest nullable diagnostics reported by the node.</p>
                </div>
                <span className="owner-status-panel__sample">{live ? (live.status?.sampled_at ? fmtTs(live.status.sampled_at) : 'No sample') : '—'}</span>
              </div>
              <OwnerPanelState label="Node status" {...livePanelState}>
                <OwnerStatusFields status={live?.status ?? null} />
              </OwnerPanelState>
            </section>

            <div className="owner-dashboard-grid" id="owner-activity">
              <OwnerPanel className="prose-section owner-panel owner-panel--map" label="Direct Sender Map" {...livePanelState}>
                <div className="owner-map-wrap">
                  <OwnerMapView ownerCoord={ownerCoord} peers={mapPeers} allPoints={mapPoints} />
                </div>
                </OwnerPanel>

              <OwnerPanel className="prose-section owner-panel owner-panel--alerts" label="Alerts" {...livePanelState}>
                <div className="owner-alerts">
                  {live?.alerts.length === 0 ? <p className="prose-note">No active alerts.</p> : null}
                  {(live?.alerts ?? []).map((alert, idx) => (
                    <article key={`${alert.level}-${idx}`} className={`owner-alert owner-alert--${alert.level}`}>
                      <strong>{alert.level.toUpperCase()}</strong>
                      <span>{alert.message}</span>
                    </article>
                  ))}
                </div>
                </OwnerPanel>

              <OwnerPanel className="prose-section owner-panel owner-panel--trend" label="Advert Trend" {...livePanelState}>
                {(live?.advertTrend24h ?? []).some((point) => point.adverts > 0)
                  ? <TrendBars points={live?.advertTrend24h ?? []} />
                  : <p className="prose-note">No adverts observed in the last 24 hours.</p>}
                </OwnerPanel>

              <OwnerPanel className="prose-section owner-panel owner-panel--links" label="RF Link Health" {...livePanelState}>
                <div className="owner-list">
                  {(live?.linkHealth ?? []).slice(0, 8).map((link) => (
                    <article key={link.peer_node_id} className="owner-list__row">
                      <div className="owner-list__primary">
                        <strong>{link.peer_name ?? link.peer_node_id}</strong>
                        <span>{link.peer_network ?? '-'}</span>
                      </div>
                      <div className="owner-list__metrics">
                        <span>{linkBadge(link)}</span>
                        <span>{formatPathLoss(link.itm_path_loss_db)}</span>
                        <span>{link.owner_to_peer}/{link.peer_to_owner}</span>
                        <span>{link.observed_count} obs</span>
                      </div>
                    </article>
                  ))}
                  {(live?.linkHealth ?? []).length === 0 ? (
                    <p className="prose-note">No link health results yet. Run a Health Check to see which observers heard your repeater.</p>
                  ) : null}
                </div>
                </OwnerPanel>

              {peerGroups.map(({ label, peers, empty, description }) => <OwnerPanel key={label} className="prose-section owner-panel owner-panel--senders"
                label={label} description={description} {...livePanelState}>
                <div className="owner-list">
                  {peers.slice(0, 8).map(peer => <article key={peer.node_id} className="owner-list__row">
                    <div className="owner-list__primary">
                      <strong>{peer.name ?? peer.node_id}</strong><span>{peer.network ?? '-'} · {peer.iata ?? '-'}</span>
                    </div>
                    <div className="owner-list__metrics">
                      <span>{peer.packets_24h} / 24h</span>
                      {description && <><span>{peer.packets_7d} / 7d</span><span>{peer.best_hops != null ? `${peer.best_hops} hops` : '-'}</span></>}
                      <span>{formatCompactTs(peer.last_seen)}</span>
                    </div>
                  </article>)}
                  {peers.length === 0 && <p className="prose-note">{empty}</p>}
                </div>
              </OwnerPanel>)}

              <OwnerPanel className="prose-section owner-panel owner-panel--neighbors" label="Heard neighbors" description={'Reported neighbors or directly received senders, sorted by last-seen recency (up to 32 nodes).'} {...livePanelState}>
                <OwnerHeardNeighbors neighbors={live?.heardNeighbors ?? []} source={live?.heardNeighborsSource} sampledAt={live?.heardNeighborsSampledAt} />
                </OwnerPanel>

              <OwnerPanel className="prose-section owner-panel owner-panel--packets" label="Live packets" title={<>Live Packets Received By {nodeRoleLabel(live?.ownerNode.role ?? null)}</>} {...livePanelState}>
                <div className="owner-packets">
                  {(live?.recentPackets ?? []).map((packet, idx) => (
                    <article key={`${packet.time}-${packet.packet_hash ?? `row-${idx}`}`} className="owner-packet">
                      <div className="owner-packet__head">
                        <strong>{PACKET_LABELS[Number(packet.packet_type ?? -1)] ?? `Type ${packet.packet_type ?? '?'}`}</strong>
                        <span>{fmtTs(packet.time)}</span>
                      </div>
                      <div className="owner-packet__meta">
                        <span>From: {packet.src_node_name ?? packet.src_node_id ?? '-'}</span>
                        <span>Sender: {packet.sender ?? '-'}</span>
                        <span>Hops: {packet.hop_count ?? '-'}</span>
                        <span>Route: {ROUTE_LABELS[Number(packet.route_type ?? -1)] ?? (packet.route_type ?? '-')}</span>
                      </div>
                      {cleanPacketBody(packet) ? <p className="owner-packet__body">{cleanPacketBody(packet)}</p> : null}
                    </article>
                  ))}
                  {(live?.recentPackets ?? []).length === 0 ? (
                    <p className="prose-note">No packets received by this node in the last 30 days.</p>
                  ) : null}
                </div>
                </OwnerPanel>
            </div>

            </>}
            <section id="owner-access" aria-labelledby="owner-access-title">
            <h2 id="owner-access-title">Access and sharing</h2>
            {isPacketSharingOwner(ownerSessionKey) ? (
              <OwnerPacketSharingSection
                settings={packetSharing}
                loading={packetSharingLoading}
                saving={packetSharingSaving}
                error={packetSharingError}
                selectedDestinationIds={packetSharingDestinationIds}
                hasDraft={packetSharingHasDraft}
                onRetry={retryPacketSharing}
                onDestination={changePacketSharingDestination}
              />
            ) : null}
            <OwnerPublicFeedSection
              settings={publicFeed}
              loading={publicFeedLoading}
              saving={publicFeedSaving}
              error={publicFeedError}
              onEnabled={savePublicFeed}
              draftEnabled={publicFeedDraft}
              onRetry={retryPublicFeed}
            />
            </section>
          </>
        ) : null}
      </div>
    </>
  );
};
