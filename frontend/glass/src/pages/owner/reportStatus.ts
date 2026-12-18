/** Use the same rounded minutes as ownerService's last-seen alerts.
 * Active in the 14-day directory is a different question from reporting now.
 */
export function reportStatus(report: string | null, now: number) {
  const time = Date.parse(report ?? '');
  if (!Number.isFinite(time) || time > now) return 'unknown';
  return Math.round((now - time) / 60_000) >= 30 ? 'overdue' : 'recent';
}
