import { VerificationPanels } from '../features/mcrs/guided/Entry.js';
import { hasGuidedFlasher } from '../features/mcrs/guidedEnabled.js';
import React from 'react';
import { Link } from 'react-router';
import { OwnerPacketSharingSection, OwnerPublicFeedSection } from '../components/owner/OwnerPortalSections.js';
import { useRuntimeFeatures } from '../config/runtimeFeatures.js';
import type { useOwnerSession } from '../features/owner/useOwnerSession.js';
import { useOwnerSharing } from '../features/owner/useOwnerSharing.js';
import { useOwnerLive } from '../features/owner/useOwnerLive.js';
import { fetchJson } from '../utils/api.js';
import { activeRepeater, fetchOwnerCsrfToken, type OwnerNode, PACKET_LABELS, ROUTE_LABELS, cleanPacketBody, fmtTs, formatCompactTs, formatPathLoss,
  isPacketSharingOwner, linkBadge, nodeRoleLabel, type LivePeer } from '../features/owner/model.js';
import { LastHopStrengthChart, TELEMETRY_SERIES, TelemetryMiniChart, TelemetryStatCard,
  TrendBars, formatUptime } from './owner/OwnerPortalCharts.js';
import { OwnerMapView } from './owner/OwnerMapView.js';
import { OwnerPanel, OwnerPanelState } from './owner/OwnerPanelState.js';
import { OwnerReadingRegion } from './owner/OwnerReadingRegion.js';
import { OwnerHeardNeighbors } from './owner/OwnerHeardNeighbors.js';
import { OwnerPriority, RepeaterPicker } from './owner/OwnerPriority.js';
import { reportStatus } from './owner/reportStatus.js';
import { OwnerSummary } from './owner/OwnerSummary.js';
import { OwnerStatusFields } from './owner/OwnerStatusFields.js';

export default function OwnerDashboard({session, canLinkRepeater}: {
  session: ReturnType<typeof useOwnerSession>;
  canLinkRepeater: boolean;
}) {
  const { privacyGeneration } = useRuntimeFeatures();
  const { dashboard, selectedNodeId, setSelectedNodeId, ownerSessionKey, ownerSessionGeneration, handleLogout } = session;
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
  const selected = nodes.find(node => node.node_id === selectedNodeId);
  const signed = hasGuidedFlasher() ? dashboard?.signedKeys?.filter(key => selected?.members.includes(key)) ?? [] : [];
  const linked = (node: OwnerNode) => node.pending && node.members.some(key => dashboard?.signedKeys?.includes(key));
  const label = (node: OwnerNode) => node.name || (linked(node) ? 'Repeater ' + node.node_id.slice(0, 8)
    : node.pending ? 'New repeater' : 'Unnamed node');
  const late = nodes.filter(node => node.node_id !== selectedNodeId && !node.pending
    && reportStatus(node.last_seen, now) !== 'recent');
  const choose = (id: string) => {
    setSelectedNodeId(id);
    if (compareNodeIds.length) setCompareNodeIds([]);
  };
  const active = nodes.filter(node => activeRepeater(node, now));
  const inactive = nodes.filter(node => node.role === 2 && !node.pending && !activeRepeater(node, now));
  const linkedNodes = nodes.filter(linked);
  const other = nodes.filter(node => !linked(node) && (node.role !== 2 || node.pending));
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
          aria-label={`View ${label(node)}`}
          aria-pressed={node.node_id === selectedNodeId}
          onClick={() => choose(node.node_id)}>
          {label(node)}
        </button>
        <span>{linked(node) ? 'Linked' : node.pending ? 'Pending' : reportStatus(node.last_seen, now) === 'overdue' ? 'Report overdue'
          : reportStatus(node.last_seen, now) === 'unknown' ? 'No report' : nodeRoleLabel(node.role)}</span>
      </div>
      <div className="owner-key">
        <span>{linked(node) ? 'Ownership verified by USB' : node.last_seen ? 'Last seen ' + fmtTs(node.last_seen) : 'No public reports'}</span>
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
    { label: 'Nodes that heard this repeater', peers: live?.heardBy ?? [], empty: 'No nodes have received packets from this node in the last 7 days.',
      description: 'Other nodes that received packets transmitted by this repeater (last 7d)' },
  ];

  if (!dashboard) return null;
  const showPackets = isPacketSharingOwner(ownerSessionKey) &&
    (packetSharing ? packetSharing.featureEnabled : !!packetSharingError);
  const showFeed = !dashboard.portalOnly && (publicFeed ? publicFeed.featureEnabled : !!publicFeedError);
  const adverts24h = live?.advertTrend24h?.reduce((sum, point) => sum + point.adverts, 0);
  return <>
    <section className="prose-section owner-field__overview" id="owner-overview">
      {selected?.pending && signed.length ? <h2 className="radio-owner-title">{label(selected)}</h2> : selected ? <OwnerPriority
        name={selected.name ?? (selected.pending ? 'New repeater' : 'Unnamed node')}
        report={live ? live.ownerNode.last_seen : selected.last_seen} pending={selected.pending}
        alerts={live?.alerts} error={livePanelState.error} onRetry={livePanelState.onRetry}
        accountWarning={!!dashboard.mqttDiagnostic}
        change={live && <div className="owner-change">
          {live.packetsSent24h.toLocaleString('en-GB')} sent · {live.packetsReceived24h.toLocaleString('en-GB')} received · 24h
        </div>}
        other={late.length > 0 && <button type="button" className="owner-other" onClick={() => choose(late[0].node_id)}>
          {late.length > 1 ? late.length + ' others without recent reports · ' : 'No recent report · '}
          Check {late[0].name ?? 'another repeater'} →
        </button>}
      /> : <h2 className="radio-owner-title">My repeaters</h2>}
      {!nodes.length && <p className="prose-note">No repeaters are linked to this account yet.</p>}
      {dashboard.mqttDiagnostic ? (
        <div className="prose-note" role="status">
          <strong>Recent MQTT publish denial</strong>
          <p>{dashboard.mqttDiagnostic.message}</p>
          <p>Last observed {fmtTs(dashboard.mqttDiagnostic.observedAt)}. This warning expires 15 minutes after the last denial.</p>
          <Link to="/docs#topic-4">MQTT troubleshooting</Link>
        </div>
      ) : null}
      <div className="owner-commands">
        <RepeaterPicker selected={selected ? nodes.indexOf(selected) : -1}
          names={nodes.map(node => label(node) + (node.pending && !linked(node) ? ' · Pending' : ''))}
          onSelect={index => choose(nodes[index].node_id)} />
        {canLinkRepeater && <Link className="site-btn site-btn--primary" to="?view=link-repeater">Link a repeater</Link>}
        <button type="button" className="site-btn site-btn--ghost" onClick={handleLogout}>Logout</button>
      </div>
      <VerificationPanels identities={signed} generation={ownerSessionGeneration}/>
      {nodes.length > 0 && <details className="owner-disclosure owner-manage">
        <summary>My repeaters ({nodes.length}){nodes.length === 1 && <span className="owner-selected-name">{label(nodes[0])}</span>}{canCompare && <span>Select a radio or use + to compare signals</span>}</summary>
        <div role="group" aria-label="Owned repeater identities">
          {linkedNodes.length > 0 && <div className="owner-node-identities owner-linked">{linkedNodes.map(card)}</div>}
          {active.length > 0 && <h2>Active · last 14 days ({active.length})</h2>}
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
      </details>}
      {(showPackets || showFeed) && <details className="owner-disclosure owner-share">
        <summary>Access and sharing{selected && <span>{label(selected)}{showFeed && ' · Account feed'}</span>}</summary>
        <section id="owner-access">
          {showPackets ? (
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
          {showFeed && <OwnerPublicFeedSection
            settings={publicFeed}
            loading={publicFeedLoading}
            saving={publicFeedSaving}
            error={publicFeedError}
            onEnabled={savePublicFeed}
            draftEnabled={publicFeedDraft}
            onRetry={retryPublicFeed}
          />}
        </section>
      </details>}
      {!selectedNodeId || (selectedPending && signed.length) ? null : selectedPending ? <p className="prose-note">This repeater is linked to your account. Telemetry will appear when it sends its first report.</p> :
      <details className="owner-disclosure">
        <summary>Network summary{live && <span>{live.incomingPeers.length} direct senders · {viableLinkCount} viable links
          {adverts24h != null && <> · {adverts24h.toLocaleString('en-GB')} adverts in 24h</>}</span>}</summary>
        <OwnerPanelState label="Live summary" {...livePanelState}>
          <OwnerSummary metrics={[
            [nodeRoleLabel(live?.ownerNode.role ?? null), live?.ownerNode.name ?? 'Unnamed'],
            ['Last Seen', fmtTs(live?.ownerNode.last_seen ?? null)],
            ['Network', live?.ownerNode.network ?? '-'], ['IATA', live?.ownerNode.iata ?? '-'],
            ['Adverts', live?.ownerNode.advert_count ?? 0],
            ['Direct Senders (24h)', live?.incomingPeers.length ?? 0], ['Viable Links', viableLinkCount],
            ['Strongest Link', strongestLink?.peer_name ?? '-'], ['Best Path Loss', formatPathLoss(strongestLink?.itm_path_loss_db ?? null)],
            ['Adverts (24h)', adverts24h ?? '—'],
            ['Packets Sent (24h)', live?.packetsSent24h ?? 0], ['Packets Received (24h)', live?.packetsReceived24h ?? 0],
          ]} />
        </OwnerPanelState>
      </details>}
    </section>

    {selectedNodeId && !selectedPending && <>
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
            <p className="prose-note">Latest diagnostics from this repeater.</p>
          </div>
          <span className="owner-status-panel__sample">{live ? (live.status?.sampled_at ? fmtTs(live.status.sampled_at) : 'No sample') : '—'}</span>
        </div>
        <OwnerPanelState label="Node status" {...livePanelState}>
          <OwnerStatusFields status={live?.status ?? null} />
        </OwnerPanelState>
      </section>

      <div className="owner-dashboard-grid owner-visuals">
        <OwnerPanel className="prose-section owner-panel owner-panel--map" label="Direct Sender Map" {...livePanelState}>
          <div className="owner-map-wrap">
            <OwnerMapView ownerCoord={ownerCoord} peers={mapPeers} allPoints={mapPoints} />
          </div>
        </OwnerPanel>

        <OwnerPanel className="prose-section owner-panel owner-panel--trend" label="Advert Trend" {...livePanelState}>
          {(live?.advertTrend24h ?? []).some((point) => point.adverts > 0)
            ? <TrendBars points={live?.advertTrend24h ?? []} />
            : <p className="prose-note">No adverts observed in the last 24 hours.</p>}
        </OwnerPanel>

      </div>
      <details className="owner-disclosure owner-reports">
        <summary>Links, neighbours and packets{live && <span>{live.linkHealth.length} RF links · {live.recentPackets.length} recent packets</span>}</summary>
        <div className="owner-dashboard-grid" id="owner-activity">
          <OwnerPanel className="prose-section owner-panel owner-panel--links" label="RF Link Health" {...livePanelState}>
            <OwnerReadingRegion className="owner-list" label="RF Link Health">
              {(live?.linkHealth ?? []).map((link) => (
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
                <p className="prose-note">No link health results yet.</p>
              ) : null}
            </OwnerReadingRegion>
          </OwnerPanel>

          {peerGroups.map(({ label, peers, empty, description }) => <OwnerPanel key={label} className="prose-section owner-panel owner-panel--senders"
            label={label} description={description} {...livePanelState}>
            <OwnerReadingRegion className="owner-list" label={label}>
              {peers.map(peer => <article key={peer.node_id} className="owner-list__row">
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
            </OwnerReadingRegion>
          </OwnerPanel>)}

          <OwnerPanel className="prose-section owner-panel owner-panel--neighbors" label="Heard neighbours" description={'Reported neighbours or directly received senders, sorted by last-seen recency (up to 32 nodes).'} {...livePanelState}>
            <OwnerHeardNeighbors neighbors={live?.heardNeighbors ?? []} source={live?.heardNeighborsSource} sampledAt={live?.heardNeighborsSampledAt} />
          </OwnerPanel>

          <OwnerPanel className="prose-section owner-panel owner-panel--packets" label="Live packets" title={<>Live Packets Received By {nodeRoleLabel(live?.ownerNode.role ?? null)}</>} {...livePanelState}>
            <OwnerReadingRegion className="owner-packets" label="Live packets">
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
            </OwnerReadingRegion>
          </OwnerPanel>
        </div>
      </details>
    </>}

  </>;
}
