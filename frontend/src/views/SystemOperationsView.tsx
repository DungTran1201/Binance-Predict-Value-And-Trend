import React, { useState, useEffect, useCallback } from 'react';
import {
  Activity,
  Cpu,
  Radio,
  Database,
  ShieldCheck,
  AlertTriangle,
  RefreshCw,
  Filter
} from 'lucide-react';
import { api } from '../services/api';
import { MonitoringOverviewResponse, TelemetryHistoryPoint } from '../types';
import { formatRelativeTime } from '../utils/formatters';
import { HealthStatePill } from '../components/operations/ObservabilityPrimitives';
import {
  MonitoringOverviewWorkspace,
  ResourceObservatoryWorkspace
} from '../components/operations/OverviewAndResourcesTabs';
import {
  StreamingExchangeWorkspace,
  StorageLakehouseWorkspace
} from '../components/operations/StreamingAndStorageTabs';
import {
  ReliabilityRecoveryWorkspace,
  AlertsAndQualityWorkspace
} from '../components/operations/ReliabilityAndAlertsTabs';

export type OperationsTab =
  | 'overview'
  | 'resources'
  | 'streaming'
  | 'storage'
  | 'reliability'
  | 'alerts'
  // Backward-compatible hash aliases
  | 'quality'
  | 'explorer'
  | 'pipelines'
  | 'system';

interface SystemOperationsViewProps {
  initialTab?: OperationsTab;
}

const normalizeWorkspaceTab = (tab: OperationsTab): 'overview' | 'resources' | 'streaming' | 'storage' | 'reliability' | 'alerts' => {
  switch (tab) {
    case 'system':
      return 'overview';
    case 'pipelines':
      return 'streaming';
    case 'explorer':
      return 'storage';
    case 'quality':
      return 'alerts';
    case 'overview':
    case 'resources':
    case 'streaming':
    case 'storage':
    case 'reliability':
    case 'alerts':
      return tab;
    default:
      return 'overview';
  }
};

export const SystemOperationsView: React.FC<SystemOperationsViewProps> = ({ initialTab = 'overview' }) => {
  const [activeTab, setActiveTab] = useState<'overview' | 'resources' | 'streaming' | 'storage' | 'reliability' | 'alerts'>(
    normalizeWorkspaceTab(initialTab)
  );
  const [overview, setOverview] = useState<MonitoringOverviewResponse | null>(null);
  const [history, setHistory] = useState<TelemetryHistoryPoint[]>([]);
  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<string | null>(null);

  // Filters & refresh rate
  const [venueFilter, setVenueFilter] = useState<string>('');
  const [marketFilter, setMarketFilter] = useState<string>('');
  const [instrumentFilter, setInstrumentFilter] = useState<string>('');
  const [windowMinutes, setWindowMinutes] = useState<number>(60);
  const [refreshMs, setRefreshMs] = useState<number>(10000); // 0 = manual

  useEffect(() => {
    setActiveTab(normalizeWorkspaceTab(initialTab));
  }, [initialTab]);

  const loadTelemetry = useCallback(async () => {
    try {
      setLoading(true);
      setError(null);
      const [ovRes, histRes] = await Promise.all([
        api.getMonitoringOverview({
          venue: venueFilter || undefined,
          market_type: marketFilter || undefined,
          instrument_id: instrumentFilter || undefined
        }),
        api.getMonitoringHistory(windowMinutes, 180, 'auto')
      ]);
      setOverview(ovRes);
      setHistory(Array.isArray(histRes?.points) ? histRes.points : []);
    } catch (err: any) {
      setError(err?.message || 'Unable to reach telemetry backend.');
    } finally {
      setLoading(false);
    }
  }, [venueFilter, marketFilter, instrumentFilter, windowMinutes]);

  useEffect(() => {
    loadTelemetry();
    if (refreshMs <= 0) return;
    const id = setInterval(loadTelemetry, refreshMs);
    return () => clearInterval(id);
  }, [loadTelemetry, refreshMs]);

  const navTabs: Array<{ id: 'overview' | 'resources' | 'streaming' | 'storage' | 'reliability' | 'alerts'; label: string; icon: React.ReactNode }> = [
    { id: 'overview', label: 'Monitoring Overview', icon: <Activity size={13} /> },
    { id: 'resources', label: 'Resource Observatory', icon: <Cpu size={13} /> },
    { id: 'streaming', label: 'Streaming & Exchange', icon: <Radio size={13} /> },
    { id: 'storage', label: 'Storage & Lakehouse', icon: <Database size={13} /> },
    { id: 'reliability', label: 'Reliability & Recovery', icon: <ShieldCheck size={13} /> },
    { id: 'alerts', label: 'Alerts & Data Quality', icon: <AlertTriangle size={13} /> }
  ];

  const liveHealthStatus = error && !overview
    ? 'UNAVAILABLE'
    : overview?.health?.overall_status || 'UNAVAILABLE';

  return (
    <div style={{ display: 'flex', flexDirection: 'column', height: '100%', background: '#0B0E11', overflow: 'hidden' }}>
      {/* Secondary Workspace Bar */}
      <div
        style={{
          background: '#12161A',
          borderBottom: '1px solid #222B35',
          padding: '8px 24px',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          flexWrap: 'wrap',
          gap: '10px'
        }}
      >
        <div style={{ display: 'flex', alignItems: 'center', gap: '8px', flexWrap: 'wrap' }}>
          <span style={{ fontSize: '11px', fontFamily: 'monospace', color: '#848E9C', fontWeight: 700, textTransform: 'uppercase' }}>
            Operations Center
          </span>
          <span style={{ color: '#222B35' }}>|</span>
          <div style={{ display: 'flex', gap: '4px', flexWrap: 'wrap' }}>
            {navTabs.map((t) => (
              <button
                key={t.id}
                onClick={() => setActiveTab(t.id)}
                style={{
                  background: activeTab === t.id ? '#222B35' : 'none',
                  border: 'none',
                  borderRadius: '4px',
                  padding: '6px 10px',
                  fontSize: '12px',
                  fontWeight: 600,
                  color: activeTab === t.id ? '#00D8FF' : '#848E9C',
                  cursor: 'pointer',
                  display: 'flex',
                  alignItems: 'center',
                  gap: '5px'
                }}
              >
                {t.icon}
                <span>{t.label}</span>
              </button>
            ))}
          </div>
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: '10px', fontSize: '11px', fontFamily: 'monospace' }}>
          <span style={{ color: '#848E9C' }}>
            Telemetry: {overview?.generated_at ? formatRelativeTime(overview.generated_at) : '—'}
          </span>
          <HealthStatePill status={liveHealthStatus} compact />
        </div>
      </div>

      {/* Global Filter & Refresh Controls */}
      <div
        style={{
          background: '#0E1217',
          borderBottom: '1px solid #1C232C',
          padding: '8px 24px',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          flexWrap: 'wrap',
          gap: '8px'
        }}
      >
        <div style={{ display: 'flex', alignItems: 'center', gap: '8px', flexWrap: 'wrap' }}>
          <Filter size={13} color="#848E9C" />
          <select className="filter-select" value={venueFilter} onChange={(e) => setVenueFilter(e.target.value)} aria-label="Filter venue">
            <option value="">All Venues</option>
            <option value="binance">binance</option>
            <option value="coinbase">coinbase</option>
          </select>
          <select className="filter-select" value={marketFilter} onChange={(e) => setMarketFilter(e.target.value)} aria-label="Filter market type">
            <option value="">All Markets</option>
            <option value="spot">spot</option>
            <option value="perpetual_futures">perpetual_futures</option>
          </select>
          <input
            type="text"
            className="filter-select"
            placeholder="Instrument (e.g. BTC-USD)"
            value={instrumentFilter}
            onChange={(e) => setInstrumentFilter(e.target.value.toUpperCase())}
            style={{ width: '165px' }}
          />
          <select className="filter-select" value={windowMinutes} onChange={(e) => setWindowMinutes(Number(e.target.value))} aria-label="History window">
            <option value={15}>Last 15m</option>
            <option value={60}>Last 1h</option>
            <option value={360}>Last 6h</option>
            <option value={1440}>Last 24h</option>
          </select>
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
          <select className="filter-select" value={refreshMs} onChange={(e) => setRefreshMs(Number(e.target.value))} aria-label="Auto refresh interval">
            <option value={5000}>Auto 5s</option>
            <option value={10000}>Auto 10s</option>
            <option value={30000}>Auto 30s</option>
            <option value={0}>Manual only</option>
          </select>
          <button className="btn btn-primary btn-sm" onClick={loadTelemetry} disabled={loading}>
            <RefreshCw size={13} className={loading ? 'spin' : ''} />
            <span>Refresh</span>
          </button>
        </div>
      </div>

      {/* Main Content */}
      <div style={{ flex: 1, overflowY: 'auto', padding: '18px 24px' }}>
        {error && (
          <div className="alert-banner error" style={{ marginBottom: '12px' }}>
            <AlertTriangle size={15} />
            <span>{error} {overview ? '(Displaying last cached telemetry — may be stale)' : ''}</span>
          </div>
        )}

        {loading && !overview ? (
          <div className="loading-state" style={{ padding: '3rem' }}>
            <RefreshCw size={24} className="spin" />
            <span>Loading live system observability snapshot...</span>
          </div>
        ) : !overview ? (
          <div className="empty-state-container">
            <AlertTriangle size={32} className="empty-state-icon" />
            <div className="empty-state-title">Telemetry Unavailable</div>
            <div className="empty-state-message">
              Could not retrieve backend monitoring snapshot. Check API availability and retry.
            </div>
          </div>
        ) : (
          <>
            {activeTab === 'overview' && (
              <MonitoringOverviewWorkspace
                overview={overview}
                history={history}
                onSwitchWorkspace={(t) => setActiveTab(t)}
              />
            )}
            {activeTab === 'resources' && <ResourceObservatoryWorkspace overview={overview} history={history} />}
            {activeTab === 'streaming' && <StreamingExchangeWorkspace overview={overview} history={history} />}
            {activeTab === 'storage' && <StorageLakehouseWorkspace overview={overview} history={history} />}
            {activeTab === 'reliability' && <ReliabilityRecoveryWorkspace overview={overview} />}
            {activeTab === 'alerts' && <AlertsAndQualityWorkspace overview={overview} />}
          </>
        )}
      </div>
    </div>
  );
};
