import { useCallback, useEffect, useState } from "react";

const POLL_MS = 2000;

async function fetchJson(path) {
  const res = await fetch(path);
  if (!res.ok) {
    throw new Error(`${res.status} ${res.statusText}`);
  }
  return res.json();
}

function formatTime(iso) {
  if (!iso) return "—";
  try {
    const d = new Date(iso);
    return d.toLocaleString(undefined, {
      month: "short",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
  } catch {
    return String(iso);
  }
}

function formatMoney(n) {
  if (typeof n !== "number" || Number.isNaN(n)) return "—";
  return n.toLocaleString(undefined, { style: "currency", currency: "USD" });
}

export default function App() {
  const [metrics, setMetrics] = useState({
    totalEvents: 0,
    totalAnomalies: 0,
    anomalyRate: 0,
  });
  const [events, setEvents] = useState([]);
  const [alerts, setAlerts] = useState([]);
  const [error, setError] = useState(null);
  const [lastOk, setLastOk] = useState(null);

  const poll = useCallback(async () => {
    try {
      const [m, ev, al] = await Promise.all([
        fetchJson("/api/metrics"),
        fetchJson("/api/events"),
        fetchJson("/api/alerts"),
      ]);
      setMetrics(m);
      setEvents(Array.isArray(ev) ? ev : []);
      setAlerts(Array.isArray(al) ? al : []);
      setError(null);
      setLastOk(new Date());
    } catch (e) {
      setError(e.message || "Request failed");
    }
  }, []);

  useEffect(() => {
    poll();
    const id = setInterval(poll, POLL_MS);
    return () => clearInterval(id);
  }, [poll]);

  const ratePct = (metrics.anomalyRate * 100).toFixed(2);

  return (
    <div className="shell">
      <div className="page">
        <header className="hero">
          <div className="hero-text">
            <p className="eyebrow">Hackathon demo</p>
            <h1>Stream Anomaly Detector</h1>
            <p className="tagline">
              Live pipeline · poll every {POLL_MS / 1000}s
            </p>
          </div>
          <div className="hero-status" aria-live="polite">
            {lastOk && (
              <span className="status-pill status-pill--ok">
                Updated {lastOk.toLocaleTimeString()}
              </span>
            )}
            {error && (
              <span className="status-pill status-pill--err">API: {error}</span>
            )}
          </div>
        </header>

        <section className="metric-deck" aria-label="Summary metrics">
          <article className="metric-card metric-card--volume">
            <div className="metric-card__top">
              <span className="metric-card__label">Total events</span>
            </div>
            <p className="metric-card__value">
              {metrics.totalEvents.toLocaleString()}
            </p>
            <p className="metric-card__hint">Ingested into the demo buffer</p>
          </article>
          <article className="metric-card metric-card--risk">
            <div className="metric-card__top">
              <span className="metric-card__label">Total anomalies</span>
            </div>
            <p className="metric-card__value">
              {metrics.totalAnomalies.toLocaleString()}
            </p>
            <p className="metric-card__hint">Score ≥ 0.7 threshold</p>
          </article>
          <article className="metric-card metric-card--rate">
            <div className="metric-card__top">
              <span className="metric-card__label">Anomaly rate</span>
            </div>
            <p className="metric-card__value">{ratePct}%</p>
            <p className="metric-card__hint">Anomalies ÷ events</p>
          </article>
        </section>

        <main className="board">
          <div className="board-grid">
            <section className="data-panel" aria-labelledby="events-heading">
              <div className="data-panel__head">
                <div>
                  <h2 id="events-heading">Live events</h2>
                  <p className="data-panel__sub">Newest first · last 100</p>
                </div>
                <span className="chip">{events.length} in buffer</span>
              </div>
              <div className="table-scroller">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th scope="col">Time</th>
                      <th scope="col">User</th>
                      <th scope="col">Amount</th>
                      <th scope="col">Category</th>
                      <th scope="col">Merchant</th>
                      <th scope="col">Location</th>
                    </tr>
                  </thead>
                  <tbody>
                    {events.length === 0 ? (
                      <tr>
                        <td colSpan={6} className="data-table__empty">
                          No events yet. Start the backend producer.
                        </td>
                      </tr>
                    ) : (
                      events.map((e) => (
                        <tr key={e.transactionId}>
                          <td className="cell-mono">{formatTime(e.timestamp)}</td>
                          <td className="cell-mono">{e.userId}</td>
                          <td className="cell-mono cell-num">{formatMoney(e.amount)}</td>
                          <td>
                            <span className="category-pill">{e.category}</span>
                          </td>
                          <td className="cell-clip">{e.merchant}</td>
                          <td className="cell-clip">{e.location}</td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            </section>

            <section
              className="data-panel data-panel--alerts"
              aria-labelledby="alerts-heading"
            >
              <div className="data-panel__head data-panel__head--alerts">
                <div>
                  <h2 id="alerts-heading">Anomaly alerts</h2>
                  <p className="data-panel__sub">Flagged stream · last 100</p>
                </div>
                <span className="chip chip--alert">{alerts.length} flagged</span>
              </div>
              <div className="table-scroller">
                <table className="data-table data-table--alerts">
                  <thead>
                    <tr>
                      <th scope="col">Score</th>
                      <th scope="col">Time</th>
                      <th scope="col">User</th>
                      <th scope="col">Amount</th>
                      <th scope="col">Location</th>
                      <th scope="col">Reasons</th>
                    </tr>
                  </thead>
                  <tbody>
                    {alerts.length === 0 ? (
                      <tr>
                        <td colSpan={6} className="data-table__empty">
                          No anomalies yet. High amounts, bursts, or location jumps
                          will appear here.
                        </td>
                      </tr>
                    ) : (
                      alerts.map((a) => {
                        const t = a.transaction;
                        const rowKey =
                          t?.transactionId ?? `${a.anomalyScore}-${t?.timestamp}`;
                        return (
                          <tr key={rowKey} className="alert-row">
                            <td className="cell-mono cell-score">
                              <span className="score-badge" title="Anomaly score">
                                {a.anomalyScore?.toFixed(2)}
                              </span>
                            </td>
                            <td className="cell-mono">{formatTime(t?.timestamp)}</td>
                            <td className="cell-mono">{t?.userId}</td>
                            <td className="cell-mono cell-num">{formatMoney(t?.amount)}</td>
                            <td className="cell-clip">{t?.location}</td>
                            <td className="cell-reasons">
                              {(a.reasons || []).join(" · ")}
                            </td>
                          </tr>
                        );
                      })
                    )}
                  </tbody>
                </table>
              </div>
            </section>
          </div>
        </main>
      </div>
    </div>
  );
}
