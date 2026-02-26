const DOM = {
  wsDot:          document.getElementById('ws-dot'),
  wsLabel:        document.getElementById('ws-label'),
  lastUpdated:    document.getElementById('last-updated'),
  statusBanner:   document.getElementById('status-banner'),
  statusIcon:     document.getElementById('status-icon'),
  statusTitle:    document.getElementById('status-title'),
  statusSub:      document.getElementById('status-sub'),
  componentsGrid: document.getElementById('components-grid'),
  componentCount: document.getElementById('component-count'),
  incidentsFeed:  document.getElementById('incidents-feed'),
  incidentCount:  document.getElementById('incident-count'),
};

class StatusWebSocket {
  constructor(onMessage) {
    this.onMessage = onMessage;
    this.ws = null;
    this.reconnectDelay = 1000;   
    this.maxDelay = 30000;       
    this.pingInterval = null;
    this.usePolling = false;
    this.connect();
  }

  connect() {
    const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const url = `${protocol}//${location.host}/ws`;

    this.ws = new WebSocket(url);

    this.ws.onopen = () => {
      this.reconnectDelay = 1000; 
      this._setStatus(true);
      this.pingInterval = setInterval(() => {
        if (this.ws.readyState === WebSocket.OPEN) {
          this.ws.send('ping');
        }
      }, 25000);
    };

    this.ws.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data);
        if (data.type !== 'pong') {
          this.onMessage(data);
        }
      } catch (err) {
        console.error('Failed to parse WS message:', err);
      }
    };

    this.ws.onclose = (event) => {
      this._setStatus(false);
      clearInterval(this.pingInterval);
      
      // If WebSocket not supported (Vercel), fall back to polling
      if (event.code === 1008) {
        console.log('WebSocket not supported, using polling mode');
        this.usePolling = true;
        DOM.wsLabel.textContent = 'Polling';
        return;
      }
      
      if (!this.usePolling) {
        setTimeout(() => this.connect(), this.reconnectDelay);
        this.reconnectDelay = Math.min(this.reconnectDelay * 2, this.maxDelay);
      }
    };

    this.ws.onerror = (err) => {
      console.error('WebSocket error:', err);
      this.ws.close();
    };
  }

  _setStatus(connected) {
    DOM.wsDot.classList.toggle('connected', connected);
    DOM.wsLabel.textContent = connected ? 'Live' : 'Reconnecting…';
  }
}


function renderBanner(pageStatus) {
  const indicator = pageStatus.indicator || 'none';
  const description = pageStatus.description || 'Unknown';

  DOM.statusBanner.className = 'status-banner';

  const map = {
    none:     { cls: 'operational', icon: '✅', sub: 'All services are running smoothly' },
    minor:    { cls: 'degraded',    icon: '⚠️', sub: 'Some services may be experiencing issues' },
    major:    { cls: 'major',       icon: '🔴', sub: 'Significant service disruption detected' },
    critical: { cls: 'critical',    icon: '🚨', sub: 'Critical outage in progress' },
  };

  const state = map[indicator] || map.none;
  DOM.statusBanner.classList.add(state.cls);
  DOM.statusIcon.textContent = state.icon;
  DOM.statusTitle.textContent = description;
  DOM.statusSub.textContent = state.sub;
}


function renderComponents(components) {
  if (!components || components.length === 0) {
    DOM.componentsGrid.innerHTML = `
      <div class="empty-state" style="grid-column:1/-1">
        <div class="empty-state__icon">🧩</div>
        <div class="empty-state__text">No components found</div>
      </div>`;
    DOM.componentCount.textContent = '0';
    return;
  }

  DOM.componentCount.textContent = components.length;

  const statusLabels = {
    operational:           'Operational',
    degraded_performance:  'Degraded',
    partial_outage:        'Partial Outage',
    major_outage:          'Major Outage',
    under_maintenance:     'Maintenance',
  };

  DOM.componentsGrid.innerHTML = components.map(c => {
    const status = c.status || 'operational';
    const label = statusLabels[status] || status;
    return `
      <div class="component-card ${status}">
        <div class="component-card__header">
          <span class="component-card__name">${escapeHtml(c.name)}</span>
          <span class="component-card__dot ${status}"></span>
        </div>
        <span class="component-card__status ${status}">${label}</span>
      </div>`;
  }).join('');
}


function renderIncidents(incidents) {
  if (!incidents || incidents.length === 0) {
    DOM.incidentsFeed.innerHTML = `
      <div class="empty-state">
        <div class="empty-state__icon">🎉</div>
        <div class="empty-state__text">No recent incidents</div>
        <div class="empty-state__sub">Everything has been running smoothly</div>
      </div>`;
    DOM.incidentCount.textContent = '0';
    return;
  }

  DOM.incidentCount.textContent = incidents.length;

  DOM.incidentsFeed.innerHTML = incidents.map(inc => {
    const status = inc.status || 'investigating';
    const impact = inc.impact || 'none';
    const createdAt = formatTime(inc.created_at);

    const updatesHtml = (inc.incident_updates || []).map(upd => `
      <div class="incident-update">
        <div class="incident-update__dot ${upd.status}"></div>
        <div class="incident-update__content">
          <div class="incident-update__status ${upd.status}">${capitalize(upd.status)}</div>
          ${upd.body ? `<div class="incident-update__body">${escapeHtml(upd.body)}</div>` : ''}
          <div class="incident-update__time">${formatTime(upd.created_at)}</div>
        </div>
      </div>
    `).join('');

    return `
      <article class="incident-card">
        <div class="incident-card__header">
          <h4 class="incident-card__title">${escapeHtml(inc.name)}</h4>
          <span class="incident-card__time">${createdAt}</span>
        </div>
        <span class="incident-card__badge ${status}">
          <span class="incident-card__badge-dot"></span>
          ${capitalize(status)}
        </span>
        <span class="incident-card__impact ${impact}">
          ${impact} impact
        </span>
        <div class="incident-card__updates">
          ${updatesHtml}
        </div>
      </article>`;
  }).join('');
}


function renderTimestamp(isoString) {
  if (!isoString) return;
  DOM.lastUpdated.textContent = `Updated ${formatTime(isoString)}`;
}


function handleUpdate(data) {
  if (data.page_status)  renderBanner(data.page_status);
  if (data.components)   renderComponents(data.components);
  if (data.incidents)    renderIncidents(data.incidents);
  if (data.last_updated) renderTimestamp(data.last_updated);
}


function escapeHtml(str) {
  if (!str) return '';
  const div = document.createElement('div');
  div.textContent = str;
  return div.innerHTML;
}

function capitalize(str) {
  if (!str) return '';
  return str.charAt(0).toUpperCase() + str.slice(1);
}

function formatTime(isoString) {
  if (!isoString) return '—';
  try {
    const d = new Date(isoString);
    return d.toLocaleString('en-US', {
      month: 'short',
      day:   'numeric',
      hour:  '2-digit',
      minute: '2-digit',
      hour12: true,
    });
  } catch {
    return isoString;
  }
}


async function fetchStatusREST() {
  try {
    const res = await fetch('/api/status');
    if (res.ok) {
      const data = await res.json();
      handleUpdate(data);
    }
  } catch (err) {
    console.error('REST fetch error:', err);
  }
}


fetchStatusREST();

new StatusWebSocket(handleUpdate);

setInterval(fetchStatusREST, 60000);
