export const MAX_UNIQUE_STATS_INFLIGHT = Math.min(
  128,
  Math.max(1, Number(process.env['STATS_UNIQUE_INFLIGHT_MAX'] ?? 32) || 32),
);

export class StatsWorkOverloadedError extends Error {
  constructor() {
    super('STATS_WORK_OVERLOADED');
    this.name = 'StatsWorkOverloadedError';
  }
}
