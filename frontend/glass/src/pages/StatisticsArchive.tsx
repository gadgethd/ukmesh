// Aggregate-only public chart snapshot, captured 17 Dec 2026 at 18:48 UTC
// from the retained UK Mesh network. The reporting window cuts through
// 10 Dec. Missing daily rows are deliberately not converted to zeroes.
const totals = [
  {day: '10 Dec', packets: 20906, multibyte: 1388, decoded: 55},
  {day: '11 Dec', packets: 418866, multibyte: 28511, decoded: 1165},
  {day: '13 Dec', packets: 105308, multibyte: 7176, decoded: 296},
];
const format = (value:number) => value.toLocaleString('en-GB');
const sum = (key:'packets'|'multibyte'|'decoded') => totals.reduce((a,b)=>a+b[key],0);
const total = sum('packets');
export const recordedDays = { total, multibyte: sum('multibyte') };
const highest = Math.max(...totals.map(day=>day.packets));
const paths = recordedDays.multibyte;
const decoded = sum('decoded');
const percent = (100*decoded/paths).toFixed(1);

export function StatisticsArchive() {
  return <section className="analysis-archive">
    <header className="analysis-head">
      <div><span className="analysis-kicker">Archive · 10–13 Dec 2026 · UTC</span>
        <h2>Recorded traffic</h2></div>
    </header>
    <div className="analysis-split">
      <div className="analysis-panel">
        <h3>Packet receptions</h3>
        <div className="analysis-metric"><strong>{format(total)}</strong></div>
        <div className="analysis-breakdown">
          {totals.map(row=><div key={row.day}>
            <span>{row.day}</span>
            <span aria-hidden="true"><i style={{width:row.packets/highest*100+'%'}}/></span>
            <b>{format(row.packets)}</b>
          </div>)}
        </div>
        <p className="analysis-note">Partial data for 10 Dec. No data for 12 Dec.</p>
      </div>
      <div className="analysis-panel">
        <h3>Multibyte paths</h3>
        <div className="analysis-ratio">
          <svg viewBox="0 0 112 112" aria-hidden="true">
            <circle cx="56" cy="56" r="48" fill="none" stroke="var(--border)" strokeWidth="9"/>
            <circle cx="56" cy="56" r="48" fill="none" stroke="var(--accent)" strokeWidth="9"
              pathLength="100" strokeDasharray={percent+' 100'} transform="rotate(-90 56 56)"/>
            <text x="56" y="62" textAnchor="middle" fontSize="20" fill="currentColor">{percent}%</text>
          </svg>
          <dl><div><dt>Fully decoded</dt><dd>{format(decoded)}</dd></div>
            <div><dt>Total paths</dt><dd>{format(paths)}</dd></div></dl>
        </div>
        <p className="analysis-note">Fully decoded paths have no unidentified hops.</p>
      </div>
    </div>
  </section>;
}
