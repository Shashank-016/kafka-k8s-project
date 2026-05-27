// All API calls go through nginx's /api/ proxy → kafka-api:5000
// This means only one port-forward (dashboard:3000) is needed.

const API_BASE = '/api';

let metricsChart = null;

// ── Utility ───────────────────────────────────────────────────────────────────

async function fetchJSON(url) {
  try {
    const res = await fetch(url);
    if (!res.ok) return null;
    return await res.json();
  } catch {
    return null;
  }
}

function metricClass(pct) {
  if (pct >= 80) return 'crit';
  if (pct >= 50) return 'warn';
  return 'ok';
}

function updateGauge(id, pct) {
  const cls = metricClass(pct);
  const valEl  = document.getElementById(`${id}-val`);
  const barEl  = document.getElementById(`${id}-bar`);
  const cardEl = document.getElementById(`${id}-card`);

  // Rebuild the value element (preserves the % span)
  valEl.innerHTML = `${pct.toFixed(1)}<span class="gauge-pct">%</span>`;
  valEl.className = `gauge-value ${cls}`;
  barEl.style.width = `${Math.min(pct, 100)}%`;
  barEl.className = `gauge-bar-fill ${cls}`;
  cardEl.className = `gauge-card ${cls}`;
}

function fmt(val, suffix = '%') {
  return val !== null && val !== undefined ? `${val}${suffix}` : '--';
}

function fmtTime(isoStr) {
  try {
    return new Date(isoStr).toLocaleTimeString();
  } catch {
    return isoStr;
  }
}

// ── Chart setup ───────────────────────────────────────────────────────────────

function initChart() {
  const ctx = document.getElementById('metricsChart').getContext('2d');
  metricsChart = new Chart(ctx, {
    type: 'line',
    data: {
      labels: [],
      datasets: [
        {
          label: 'CPU %',
          data: [],
          borderColor: '#60a5fa',
          backgroundColor: 'rgba(96,165,250,0.08)',
          borderWidth: 2,
          pointRadius: 2,
          tension: 0.4,
          fill: true,
        },
        {
          label: 'Memory %',
          data: [],
          borderColor: '#a78bfa',
          backgroundColor: 'rgba(167,139,250,0.08)',
          borderWidth: 2,
          pointRadius: 2,
          tension: 0.4,
          fill: true,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: { duration: 300 },
      plugins: {
        legend: { labels: { color: '#9ca3af', font: { size: 11 } } },
      },
      scales: {
        x: {
          ticks: { color: '#6b7280', font: { size: 10 }, maxTicksLimit: 8 },
          grid:  { color: '#1f2937' },
        },
        y: {
          min: 0,
          max: 100,
          ticks: { color: '#6b7280', font: { size: 10 }, callback: v => `${v}%` },
          grid:  { color: '#1f2937' },
        },
      },
    },
  });
}

function updateChart(labels, cpuData, memData) {
  if (!metricsChart) return;
  metricsChart.data.labels          = labels;
  metricsChart.data.datasets[0].data = cpuData;
  metricsChart.data.datasets[1].data = memData;
  metricsChart.update('none'); // skip animation for live updates
}

// ── Table renderers ───────────────────────────────────────────────────────────

function renderMetricsTable(rows) {
  const tbody = document.getElementById('metrics-tbody');
  if (!rows || rows.length === 0) {
    tbody.innerHTML = '<tr><td colspan="5" style="color:#4b5563;padding:16px 10px;">No data yet</td></tr>';
    return;
  }
  tbody.innerHTML = rows.map(r => `
    <tr>
      <td>${fmtTime(r.received_at)}</td>
      <td class="sev-${r.severity}">${r.severity || '--'}</td>
      <td>${r.cpu_percent != null ? r.cpu_percent.toFixed(1) + '%' : '--'}</td>
      <td>${r.memory_percent != null ? r.memory_percent.toFixed(1) + '%' : '--'}</td>
      <td>${r.disk_percent != null ? r.disk_percent.toFixed(1) + '%' : '--'}</td>
    </tr>
  `).join('');
}

function renderAlertsTable(alerts) {
  const tbody = document.getElementById('alerts-tbody');
  if (!alerts || alerts.length === 0) {
    tbody.innerHTML = '<tr><td colspan="6" style="color:#4b5563;padding:16px 10px;">No active alerts</td></tr>';
    return;
  }
  tbody.innerHTML = alerts.map(a => `
    <tr>
      <td>${fmtTime(a.timestamp)}</td>
      <td class="sev-${a.alert_severity}">${a.alert_severity}</td>
      <td>${a.metric}</td>
      <td>${a.value != null ? a.value.toFixed(1) + '%' : '--'}</td>
      <td>${a.threshold != null ? a.threshold + '%' : '--'}</td>
      <td>
        <button onclick="acknowledgeAlert(${a.id})"
          style="background:#1f2937;color:#9ca3af;border:1px solid #374151;
                 border-radius:4px;padding:2px 8px;cursor:pointer;font-size:11px;">
          Ack
        </button>
      </td>
    </tr>
  `).join('');
}

async function acknowledgeAlert(id) {
  await fetch(`${API_BASE}/alerts/acknowledge/${id}`, { method: 'POST' });
  await refreshAlerts();
}

// ── Data refresh loops ────────────────────────────────────────────────────────

async function refreshMetrics() {
  const [latestData, summary] = await Promise.all([
    fetchJSON(`${API_BASE}/metrics/latest?limit=30`),
    fetchJSON(`${API_BASE}/metrics/summary`),
  ]);

  const dot    = document.getElementById('status-dot');
  const status = document.getElementById('conn-status');

  if (!summary) {
    dot.className    = 'status-dot disconnected';
    status.textContent = 'API Disconnected';
    return;
  }

  dot.className    = 'status-dot connected';
  status.textContent = 'Connected';

  // Gauges
  updateGauge('cpu',  summary.current_cpu    || 0);
  updateGauge('mem',  summary.current_memory || 0);
  updateGauge('disk', summary.current_disk   || 0);

  // Status bar
  document.getElementById('total-messages').textContent = summary.total_messages || 0;
  document.getElementById('last-update').textContent    = new Date().toLocaleTimeString();

  // Alert badge
  const alertCount = summary.alerts_count || 0;
  const badge      = document.getElementById('alert-badge');
  const banner     = document.getElementById('alert-banner');
  if (alertCount > 0) {
    badge.style.display = 'inline-block';
    document.getElementById('alert-badge-count').textContent = alertCount;
    banner.classList.remove('hidden');
    document.getElementById('alert-banner-text').textContent =
      `${alertCount} unacknowledged alert${alertCount > 1 ? 's' : ''} detected`;
  } else {
    badge.style.display = 'none';
    banner.classList.add('hidden');
  }

  // Chart + table
  if (latestData && latestData.length > 0) {
    const recent = [...latestData].reverse(); // API returns newest-first, flip for chart
    const chartRows = recent.slice(-30);

    const chartLabels = chartRows.map(r => fmtTime(r.received_at));
    const cpuSeries   = chartRows.map(r => r.cpu_percent    || 0);
    const memSeries   = chartRows.map(r => r.memory_percent || 0);
    updateChart(chartLabels, cpuSeries, memSeries);

    // Table shows newest-first (take first 20 of original newest-first array)
    renderMetricsTable(latestData.slice(0, 20));
  }
}

async function refreshStats() {
  const stats = await fetchJSON(`${API_BASE}/metrics/stats?minutes=60`);
  if (!stats) return;

  document.getElementById('avg-cpu').textContent   = fmt(stats.avg_cpu);
  document.getElementById('max-cpu').textContent   = fmt(stats.max_cpu);
  document.getElementById('min-cpu').textContent   = fmt(stats.min_cpu);
  document.getElementById('avg-mem').textContent   = fmt(stats.avg_memory);
  document.getElementById('max-mem').textContent   = fmt(stats.max_memory);
  document.getElementById('min-mem').textContent   = fmt(stats.min_memory);
  document.getElementById('avg-disk').textContent  = fmt(stats.avg_disk);
  document.getElementById('max-disk').textContent  = fmt(stats.max_disk);
  document.getElementById('min-disk').textContent  = fmt(stats.min_disk);
  document.getElementById('sample-count').textContent = stats.sample_count || '--';
}

async function refreshAlerts() {
  const alerts = await fetchJSON(`${API_BASE}/alerts`);
  renderAlertsTable(alerts);
}

// ── Bootstrap ─────────────────────────────────────────────────────────────────

initChart();

// Initial load
refreshMetrics();
refreshStats();
refreshAlerts();

// Polling intervals
setInterval(refreshMetrics, 3000);   // gauges, chart, table every 3 s
setInterval(refreshStats,   10000);  // 60-min stats every 10 s
setInterval(refreshAlerts,  10000);  // alert table every 10 s
