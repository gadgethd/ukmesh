export function OwnerSummary({ metrics }: { metrics: [string, string | number][] }) {
  return <div className="site-stats-grid site-stats-grid--6 owner-summary-grid">
    {metrics.map(([label, value]) => <div className="site-stat" key={label}>
      <span className="site-stat__value">{value}</span>
      <span className="site-stat__label">{label}</span>
    </div>)}
  </div>;
}
