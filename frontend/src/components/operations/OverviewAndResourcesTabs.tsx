import React from 'react';
import {
  Activity,
  Cpu,
  Database,
  HardDrive,
  Radio,
  Server,
  AlertTriangle
} from 'lucide-react';
import { MonitoringOverviewResponse, TelemetryHistoryPoint } from '../../types';
import { formatDateTime, formatNumber, formatRelativeTime } from '../../utils/formatters';
import { HealthStatePill, TelemetryLineChart, UtilizationBar } from './ObservabilityPrimitives';

interface WorkspaceProps {
  overview: MonitoringOverviewResponse;
  history: TelemetryHistoryPoint[];
  onSwitchWorkspace?: (tab: 'alerts' | 'reliability' | 'streaming' | 'storage' | 'resources') => void;
}

export const MonitoringOverviewWorkspace: React.FC<WorkspaceProps> = ({
  overview,
  history,
  onSwitchWorkspace
}) => {
  const { health, resources, streaming, alerts, telemetry_freshness } = overview;
  const measured = resources.measured;

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '16px' }}>
      {/* Top KPI Strip */}
      <div className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">Overall System Health</span>
            <Server size={16} color="#00D8FF" />
          </div>
          <div style={{ margin: '6px 0' }}>
            <HealthStatePill status={health.overall_status} />
          </div>
          <div className="kpi-subtext">
            Profile: <strong>{resources.profile.toUpperCase()}</strong> ({resources.embedded_in_api ? 'Embedded' : 'Decoupled'})
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">Process RSS / Profile Budget</span>
            <Cpu size={16} color="#00D8FF" />
          </div>
          <div className="kpi-value">
            {measured.process_rss_mb} MB
          </div>
          <div className="kpi-subtext">
            {measured.budget_utilization_pct}% of {resources.limits.total_memory_mb} MB budget • Host CPU {measured.host_cpu_percent ?? '—'}%
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">Streaming & Broker Status</span>
            <Radio size={16} color="#00D8FF" />
          </div>
          <div className="kpi-value" style={{ fontSize: '1.15rem' }}>
            {streaming.streaming_enabled ? `${streaming.sources.filter((s) => s.connected).length}/${streaming.sources.length} Sources` : 'DISABLED'}
          </div>
          <div className="kpi-subtext">
            Lag: {streaming.broker.total_consumer_lag} msgs • {streaming.throughput_eps != null ? `${streaming.throughput_eps} ev/s` : 'Sampling rate...'}
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">Active Alerts & Telemetry Age</span>
            <AlertTriangle size={16} color={health.alert_counts.critical > 0 ? '#F6465D' : '#FCD535'} />
          </div>
          <div className="kpi-value" style={{ color: health.alert_counts.critical > 0 ? '#F6465D' : health.alert_counts.warning > 0 ? '#FCD535' : '#0ECB81' }}>
            {health.alert_counts.total} Active
          </div>
          <div className="kpi-subtext">
            {health.alert_counts.critical} CRIT / {health.alert_counts.warning} WARN • Telemetry {telemetry_freshness.last_sample_at ? formatRelativeTime(telemetry_freshness.last_sample_at) : '—'}
          </div>
        </div>
      </div>

      {/* Dependency Status Matrix */}
      <div className="panel">
        <div className="panel-header">
          <div className="panel-title">
            <Activity size={16} color="var(--accent-cyan)" />
            <span>Dependency Health Matrix (Live Probes)</span>
          </div>
          <span style={{ fontSize: '11px', fontFamily: 'var(--font-mono)', color: '#848E9C' }}>
            Evaluated: {formatDateTime(health.evaluated_at)}
          </span>
        </div>
        <div className="grid-3-cols">
          {Object.entries(health.dependencies).map(([name, info]) => (
            <div key={name} className="mini-card" style={{ display: 'flex', flexDirection: 'column', gap: '8px' }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                <span style={{ textTransform: 'uppercase', fontSize: '11px', fontWeight: 700, color: '#EAECEF' }}>{name}</span>
                <HealthStatePill status={info.status} compact />
              </div>
              <div style={{ fontSize: '12px', color: '#848E9C' }}>{info.detail || 'No detail'}</div>
            </div>
          ))}
        </div>
      </div>

      {/* Quick History + Active Incident Summary */}
      <div className="grid-2-cols">
        <TelemetryLineChart
          title="Process Budget & Host RAM Utilization (%)"
          points={history}
          unit="%"
          warnLine={80}
          fixedMax={100}
          series={[
            { key: 'budget_utilization_pct', label: 'RSS Budget %', color: '#00D8FF' },
            { key: 'host_ram_used_pct', label: 'Host RAM %', color: '#A855F7' },
            { key: 'host_cpu_percent', label: 'Host CPU %', color: '#F59E0B' }
          ]}
        />

        <div className="panel">
          <div className="panel-header">
            <div className="panel-title">
              <AlertTriangle size={16} color="var(--accent-yellow)" />
              <span>Incident & Alert Summary</span>
            </div>
            {onSwitchWorkspace && (
              <button className="btn btn-secondary btn-sm" onClick={() => onSwitchWorkspace('alerts')}>
                Open Alert Center
              </button>
            )}
          </div>
          {alerts.length === 0 ? (
            <div className="empty-state" style={{ padding: '1.25rem' }}>
              <p style={{ margin: 0, color: '#0ECB81', fontWeight: 600 }}>
                All monitored dependency, resource, and recovery thresholds are within normal operating limits.
              </p>
            </div>
          ) : (
            <div style={{ display: 'flex', flexDirection: 'column', gap: '8px' }}>
              {alerts.slice(0, 5).map((al) => (
                <div
                  key={`${al.alert_id}-${al.instrument_id || 'all'}`}
                  style={{
                    padding: '10px 12px',
                    background: '#161B22',
                    borderLeft: `3px solid ${al.severity === 'CRITICAL' ? '#F6465D' : al.severity === 'WARNING' ? '#FCD535' : '#00D8FF'}`,
                    borderRadius: '4px',
                    display: 'flex',
                    justifyContent: 'space-between',
                    gap: '12px'
                  }}
                >
                  <div>
                    <div style={{ fontSize: '12px', fontWeight: 700, color: '#EAECEF' }}>{al.title}</div>
                    <div style={{ fontSize: '11px', color: '#848E9C', marginTop: '2px' }}>{al.probable_cause}</div>
                  </div>
                  <div style={{ textAlign: 'right', fontFamily: 'var(--font-mono)', fontSize: '11px', whiteSpace: 'nowrap' }}>
                    <HealthStatePill status={al.severity} compact />
                    <div style={{ color: '#B7BDC6', marginTop: '4px' }}>{al.actual_value}</div>
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>
      </div>
    </div>
  );
};

export const ResourceObservatoryWorkspace: React.FC<WorkspaceProps> = ({ overview, history }) => {
  const { resources, storage } = overview;
  const m = resources.measured;
  const duck: Record<string, any> = resources.duckdb || {};
  const workerMap = Object.entries((resources.workers?.workers || {}) as Record<string, any>);

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '16px' }}>
      {/* Clear separation: Process Budget vs Host RAM vs Disk */}
      <div className="grid-2-cols">
        <div className="panel" style={{ display: 'flex', flexDirection: 'column', gap: '14px' }}>
          <div className="panel-header" style={{ marginBottom: 0 }}>
            <div className="panel-title">
              <Cpu size={16} color="var(--accent-cyan)" />
              <span>Process Budget vs. Host Physical Resources</span>
            </div>
            <span className="badge badge-neutral">PID {m.process_pid}</span>
          </div>

          <UtilizationBar
            label="Process RSS vs. Profile Memory Budget"
            value={m.process_rss_mb}
            max={m.memory_budget_mb}
            unit=" MB"
            pctOverride={m.budget_utilization_pct}
            subtitle={`Strictly capped by ${resources.profile.toUpperCase()} profile (${resources.limits.total_memory_mb} MB target)`}
          />
          <UtilizationBar
            label="Host Physical RAM (Machine Total)"
            value={m.host_ram_used_mb ?? undefined}
            max={m.host_ram_total_mb}
            unit=" MB"
            pctOverride={m.host_ram_used_pct}
            warnPct={85}
            critPct={95}
            subtitle={`${m.host_ram_available_mb} MB physical RAM available`}
          />
          <UtilizationBar
            label="Host Disk Utilization"
            value={m.disk_used_gb ?? undefined}
            max={m.disk_total_gb ?? undefined}
            unit=" GB"
            pctOverride={m.disk_used_pct ?? undefined}
            warnPct={85}
            critPct={95}
            subtitle={`${m.disk_free_gb} GB free space remaining`}
          />

          <div className="grid-2-cols">
            <div className="mini-card">
              <div className="mini-card-label">Process CPU</div>
              <div className="mini-card-value">{m.process_cpu_percent}%</div>
            </div>
            <div className="mini-card">
              <div className="mini-card-label">Host CPU Total</div>
              <div className="mini-card-value">{m.host_cpu_percent ?? '—'}%</div>
            </div>
          </div>
        </div>

        <div className="panel" style={{ display: 'flex', flexDirection: 'column', gap: '12px' }}>
          <div className="panel-header" style={{ marginBottom: 0 }}>
            <div className="panel-title">
              <Database size={16} color="var(--accent-cyan)" />
              <span>DuckDB OLAP & Worker Utilization</span>
            </div>
            <span className="badge badge-neutral">{duck.memory_limit || resources.limits.duckdb_memory_limit}</span>
          </div>

          <div className="grid-3-cols">
            <div className="mini-card">
              <div className="mini-card-label">DuckDB Threads</div>
              <div className="mini-card-value">{duck.threads ?? resources.limits.duckdb_threads}</div>
            </div>
            <div className="mini-card">
              <div className="mini-card-label">Last Query Latency</div>
              <div className="mini-card-value" style={{ fontSize: '1rem' }}>
                {duck.last_query_ms != null ? `${duck.last_query_ms} ms` : '—'}
              </div>
            </div>
            <div className="mini-card">
              <div className="mini-card-label">DuckDB Temp Usage</div>
              <div className="mini-card-value" style={{ fontSize: '1rem' }}>
                {duck.temp_dir_mb != null ? `${duck.temp_dir_mb} MB` : '—'}
              </div>
            </div>
          </div>

          <div style={{ fontSize: '12px', fontWeight: 700, color: '#EAECEF', marginTop: '4px' }}>
            Worker Heartbeats ({resources.embedded_in_api ? 'Embedded LITE Runtime' : 'Decoupled Workers'})
          </div>
          {workerMap.length === 0 ? (
            <div style={{ fontSize: '12px', color: '#848E9C', padding: '10px', background: '#161B22', borderRadius: '6px' }}>
              {resources.embedded_in_api
                ? `Embedded API runtime owns consumer & pipeline execution (Queue cap ${resources.limits.stream_queue_maxsize}, Concurrency ${resources.limits.worker_concurrency}).`
                : `Worker telemetry state: ${resources.workers?.status || 'UNAVAILABLE'}`}
            </div>
          ) : (
            <div style={{ display: 'flex', flexDirection: 'column', gap: '6px' }}>
              {workerMap.map(([wid, w]) => (
                <div key={wid} style={{ display: 'flex', justifyContent: 'space-between', padding: '8px 10px', background: '#161B22', borderRadius: '4px', fontSize: '12px' }}>
                  <span><strong>{wid}</strong> ({w.role}, PID {w.pid})</span>
                  <span style={{ fontFamily: 'var(--font-mono)' }}>
                    {w.rss_mb} MB • CPU {w.cpu_percent}% • <HealthStatePill status={w.state} compact />
                  </span>
                </div>
              ))}
            </div>
          )}
        </div>
      </div>

      {/* Resource History Charts */}
      <div className="grid-2-cols">
        <TelemetryLineChart
          title="Process RSS Memory History (MB)"
          points={history}
          unit=" MB"
          warnLine={m.memory_budget_mb * 0.8}
          series={[{ key: 'process_rss_mb', label: 'Process RSS', color: '#00D8FF' }]}
        />
        <TelemetryLineChart
          title="CPU Utilization History (%)"
          points={history}
          unit="%"
          warnLine={85}
          fixedMax={100}
          series={[
            { key: 'process_cpu_percent', label: 'Process CPU', color: '#0ECB81' },
            { key: 'host_cpu_percent', label: 'Host CPU', color: '#F59E0B' }
          ]}
        />
      </div>

      {/* All Storage Layers Footprint */}
      <div className="panel">
        <div className="panel-header">
          <div className="panel-title">
            <HardDrive size={16} color="var(--accent-cyan)" />
            <span>Storage Footprints Across All Platform Directories</span>
          </div>
          <span style={{ fontSize: '11px', color: '#848E9C', fontFamily: 'var(--font-mono)' }}>
            Total Tracked: {formatNumber(storage.total_tracked_mb, 3)} MB • Reconciled:{' '}
            {storage.reconciled_at ? formatRelativeTime(storage.reconciled_at) : 'Pending background scan'}
          </span>
        </div>
        <div className="grid-3-cols">
          {storage.layers.map((l) => (
            <div key={l.layer} className="mini-card">
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                <span className="mini-card-label" style={{ textTransform: 'uppercase' }}>{l.layer}</span>
                {l.telemetry_state !== 'LIVE' && <HealthStatePill status={l.telemetry_state} compact />}
              </div>
              <div className="mini-card-value">{l.size_mb} MB</div>
              <div style={{ fontSize: '11px', color: '#848E9C', fontFamily: 'var(--font-mono)' }}>
                {l.cap_mb != null ? `Cap ${l.cap_mb} MB (${l.utilization_pct ?? 0}%)` : `${formatNumber(l.size_bytes, 0)} bytes`}
              </div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
};
