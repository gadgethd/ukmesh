import type { WSConnectionState } from '../../features/realtime/protocol.js';

const dateTime = new Intl.DateTimeFormat(undefined, { dateStyle: 'short', timeStyle: 'medium' });

export function PacketHistoryGap({ gap }: { gap: NonNullable<WSConnectionState['historyGap']> }) {
  return <span role="status">Packet history gap after {dateTime.format(gap.after)}.{' '}
    {gap.resumedAt === null ? 'Reconnecting for a fresh snapshot.' : `Snapshot restored at ${dateTime.format(gap.resumedAt)}.`}
  </span>;
}
