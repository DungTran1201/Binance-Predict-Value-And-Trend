import React, { useState } from 'react';
import { Radio, Database, Layers, Clock } from 'lucide-react';
import { MonitoringOverviewResponse, TelemetryHistoryPoint } from '../../types';
import { formatDateTime, formatNumber } from '../../utils/formatters';
import { HealthStatePill, TelemetryLineChart, UtilizationBar } from './ObservabilityPrimitives';
import { PipelineObservatory } from '../../views/PipelineObservatory';
import { DataExplorer } from '../../views/DataExplorer';

interface StreamingProps {
  overview: MonitoringOverviewResponse;
  history: TelemetryHistoryPoint[];
}

export const StreamingExchangeWorkspace: React.FC<StreamingProps> = ({ overview, history }) => {
  const [showBatchPipelines, setShowBatchPipelines] = useState(false);
  const { streaming, resources } = overview;
  const broker = streaming.broker;
  const q = streaming.queue || {};
  const cons = streaming.consumer || {};

  if (showBatchPipelines) {
    return (
      <div style={{ display: 'flex', flexDirection: 'column', gap: '12px' }}>
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
          <span style={{ fontSize: '12px', color: '#848E9C' }}>Viewing Batch Pipeline Observatory & Node DAG</span>
          <button className="btn btn-secondary btn-sm" onClick={() => setShowBatchPipelines(false)}>
            Back to Streaming &amp; Exchange Telemetry
          </button>
        </div>
        <PipelineObservatory />
      </div>
    );
  }

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '16px' }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', flexWrap: 'wrap', gap: '8px' }}>
        <div style={{ display: 'flex', gap: '8px', alignItems: 'center' }}>
          <HealthStatePill status={streaming.streaming_enabled ? streaming.status : 'UNAVAILABLE'} />
          <span style={{ fontSize: '12px', color: '#848E9C' }}>
            UI WS Clients: <strong style={{ color: '#EAECEF' }}>{streaming.ws_clients}</strong> • Rate Limits (429):{' '}
            <strong style={{ color: streaming.rate_limit_count > 0 ? '#FCD535' : '#EAECEF' }}>{streaming.rate_limit_count}</strong>
          </span>
        </div>
        <button className="btn btn-secondary btn-sm" onClick={() => setShowBatchPipelines(true)}>
          Inspect Batch Pipeline Observatory &amp; DAG
        </button>
      </div>

      {/* Top Streaming Counters */}
      <div className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">Received / Published</span>
            <Radio size={15} color="#00D8FF" />
          </div>
          <div className="kpi-value" style={{ fontSize: '1.15rem' }}>
            {formatNumber(streaming.events_received, 0)} / {formatNumber(streaming.events_published, 0)}
          </div>
          <div className="kpi-subtext">
            Throughput: {streaming.throughput_eps != null ? `${streaming.throughput_eps} events/s` : 'Sampling...'}
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">Consumed / Persisted</span>
            <Database size={15} color="#0ECB81" />
          </div>
          <div className="kpi-value" style={{ fontSize: '1.15rem' }}>
            {formatNumber(streaming.events_consumed, 0)} / {formatNumber(streaming.events_persisted, 0)}
          </div>
          <div className="kpi-subtext">
            ACK: {formatNumber(cons.ack_count ?? 0, 0)} • NAK: {cons.nak_count ?? 0} • Fails: {cons.processing_failures ?? 0}
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">NATS Stream &amp; Consumer Lag</span>
            <Layers size={15} color="#A855F7" />
          </div>
          <div className="kpi-value" style={{ fontSize: '1.15rem' }}>
            {formatNumber(broker.messages, 0)} msgs
          </div>
          <div className="kpi-subtext">
            Lag: {broker.total_consumer_lag} • Store: {(broker.bytes / (1024 * 1024)).toFixed(2)} MB • Reconnects: {streaming.reconnect_count}
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">Bounded Ingress Queue</span>
            <Clock size={15} color={q.backpressure_active ? '#FCD535' : '#0ECB81'} />
          </div>
          <div className="kpi-value" style={{ fontSize: '1.15rem' }}>
            {q.queue_depth ?? 0} / {q.queue_maxsize ?? resources.limits.stream_queue_maxsize}
          </div>
          <div className="kpi-subtext">
            Occupancy: {q.occupancy_pct ?? 0}% • Backpressure: {q.backpressure_active ? 'ACTIVE' : 'NORMAL'} ({q.backpressure_events ?? 0} hits)
          </div>
        </div>
      </div>

      {/* Throughput & Lag History */}
      <div className="grid-2-cols">
        <TelemetryLineChart
          title="Live Ingestion Throughput (events/sec)"
          points={history}
          unit=" ev/s"
          series={[{ key: 'throughput_eps', label: 'Throughput', color: '#00D8FF' }]}
        />
        <TelemetryLineChart
          title="Consumer Lag & Queue Depth"
          points={history}
          warnLine={500}
          series={[
            { key: 'consumer_lag', label: 'Broker Lag', color: '#FCD535' },
            { key: 'queue_depth', label: 'Queue Depth', color: '#A855F7' }
          ]}
        />
      </div>

      {/* Multi-Venue Connector Matrix */}
      <div className="panel">
        <div className="panel-header">
          <div className="panel-title">
            <Radio size={16} color="var(--accent-cyan)" />
            <span>Multi-Venue Connectors &amp; Market Feeds</span>
          </div>
          <span style={{ fontSize: '11px', color: '#848E9C' }}>
            Strictly separated by venue &amp; market_type
          </span>
        </div>

        {streaming.sources.length === 0 ? (
          <div className="empty-state">No connectors match active filters.</div>
        ) : (
          <div className="table-wrapper">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Station</th>
                  <th>Connector</th>
                  <th>Venue / Market</th>
                  <th>Instruments</th>
                  <th>Status</th>
                  <th className="num">Received</th>
                  <th className="num">Reconnects</th>
                  <th className="num">Rate Limits</th>
                  <th>Freshness</th>
                </tr>
              </thead>
              <tbody>
                {streaming.sources.map((src) => (
                  <tr key={src.source_id}>
                    <td style={{ fontFamily: 'var(--font-mono)', fontWeight: 700, color: '#00D8FF' }}>{src.station_code}</td>
                    <td>
                      <div style={{ fontWeight: 600, color: '#EAECEF' }}>{src.name}</div>
                      <div style={{ fontSize: '11px', color: '#848E9C' }}>{src.endpoint || src.stream_type}</div>
                    </td>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '12px' }}>
                      {src.venue} / {src.market_type}
                    </td>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>
                      {src.instruments.join(', ') || '—'}
                    </td>
                    <td><HealthStatePill status={src.status} compact /></td>
                    <td className="num">{formatNumber(src.received_count, 0)}</td>
                    <td className="num">{src.reconnect_count}</td>
                    <td className="num" style={{ color: src.rate_limit_count > 0 ? '#FCD535' : undefined }}>
                      {src.rate_limit_count}
                    </td>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>
                      {src.freshness_age_sec != null ? `${src.freshness_age_sec}s ago` : 'Awaiting tick'}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {/* JetStream Consumer & Per-Instrument Freshness */}
      <div className="grid-2-cols">
        <div className="panel">
          <div className="panel-header">
            <div className="panel-title"><span>NATS JetStream Durable Consumers</span></div>
            <span className="badge badge-neutral">{broker.stream || 'MARKET_EVENTS'}</span>
          </div>
          {broker.consumers.length === 0 ? (
            <div className="empty-state">No active JetStream consumer metadata available.</div>
          ) : (
            <div className="table-wrapper">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Consumer</th>
                    <th className="num">Pending</th>
                    <th className="num">Ack Pending</th>
                    <th className="num">Redelivered</th>
                    <th className="num">Total Lag</th>
                  </tr>
                </thead>
                <tbody>
                  {broker.consumers.map((c) => (
                    <tr key={c.name}>
                      <td style={{ fontFamily: 'var(--font-mono)', fontWeight: 600 }}>{c.name}</td>
                      <td className="num">{c.num_pending}</td>
                      <td className="num">{c.num_ack_pending}</td>
                      <td className="num" style={{ color: c.num_redelivered > 0 ? '#FCD535' : undefined }}>{c.num_redelivered}</td>
                      <td className="num" style={{ fontWeight: 700 }}>{c.lag}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>

        <div className="panel">
          <div className="panel-header">
            <div className="panel-title"><span>Live Instrument Data Freshness</span></div>
          </div>
          {streaming.freshness.length === 0 ? (
            <div className="empty-state">No tracked venue stream timestamps yet.</div>
          ) : (
            <div className="table-wrapper">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Venue / Market</th>
                    <th>Instrument</th>
                    <th>Stream</th>
                    <th className="num">Age (s)</th>
                    <th>State</th>
                  </tr>
                </thead>
                <tbody>
                  {streaming.freshness.map((f) => (
                    <tr key={`${f.venue}-${f.market_type}-${f.symbol}-${f.stream}`}>
                      <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>{f.venue}/{f.market_type}</td>
                      <td style={{ fontWeight: 700 }}>{f.symbol}</td>
                      <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>{f.stream}</td>
                      <td className="num">{f.age_sec.toFixed(1)}s</td>
                      <td><HealthStatePill status={f.status} compact /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </div>
    </div>
  );
};

export const StorageLakehouseWorkspace: React.FC<StreamingProps> = ({ overview, history }) => {
  const [showExplorer, setShowExplorer] = useState(false);
  const { storage, resources } = overview;
  const duck: Record<string, any> = resources.duckdb || {};

  if (showExplorer) {
    return (
      <div style={{ display: 'flex', flexDirection: 'column', gap: '12px' }}>
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
          <span style={{ fontSize: '12px', color: '#848E9C' }}>Inspecting Data Explorer &amp; Lake Catalog</span>
          <button className="btn btn-secondary btn-sm" onClick={() => setShowExplorer(false)}>
            Back to Storage &amp; Lakehouse Monitoring
          </button>
        </div>
        <DataExplorer />
      </div>
    );
  }

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '16px' }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', flexWrap: 'wrap', gap: '8px' }}>
        <span style={{ fontSize: '12px', color: '#848E9C' }}>
          Total Tracked Footprint: <strong style={{ color: '#EAECEF' }}>{formatNumber(storage.total_tracked_mb, 3)} MB</strong>
          {' '}• Background Reconcile:{' '}
          <strong>{storage.reconciled_at ? formatDateTime(storage.reconciled_at) : 'Pending initial reconcile'}</strong>
        </span>
        <button className="btn btn-secondary btn-sm" onClick={() => setShowExplorer(true)}>
          Open Data Explorer &amp; Parquet Preview
        </button>
      </div>

      {/* Retention Bars for Bounded Layers */}
      <div className="panel" style={{ display: 'flex', flexDirection: 'column', gap: '14px' }}>
        <div className="panel-header" style={{ marginBottom: 0 }}>
          <div className="panel-title">
            <Database size={16} color="var(--accent-cyan)" />
            <span>Medallion &amp; Broker Retention Utilization</span>
          </div>
          <span className="badge badge-neutral">DuckDB {duck.memory_limit || resources.limits.duckdb_memory_limit}</span>
        </div>
        <div className="grid-2-cols">
          {storage.layers
            .filter((l) => l.cap_mb != null)
            .map((l) => (
              <UtilizationBar
                key={l.layer}
                label={`${l.layer.toUpperCase()} Layer`}
                value={l.size_mb}
                max={l.cap_mb}
                unit=" MB"
                pctOverride={l.utilization_pct}
                warnPct={85}
                critPct={100}
                subtitle={
                  l.growth_mb_per_hr != null
                    ? `Measured growth: ${l.growth_mb_per_hr >= 0 ? '+' : ''}${l.growth_mb_per_hr} MB/hr`
                    : 'Collecting baseline samples for growth rate...'
                }
              />
            ))}
        </div>
      </div>

      {/* Storage Growth Charts */}
      <div className="grid-2-cols">
        <TelemetryLineChart
          title="Medallion Parquet &amp; Raw Growth (MB)"
          points={history}
          unit=" MB"
          series={[
            { key: 'bronze_mb', label: 'Bronze', color: '#F59E0B' },
            { key: 'silver_mb', label: 'Silver', color: '#00D8FF' },
            { key: 'gold_mb', label: 'Gold', color: '#0ECB81' }
          ]}
        />
        <TelemetryLineChart
          title="SQL DB, WAL, NATS &amp; Temp Storage (MB)"
          points={history}
          unit=" MB"
          series={[
            { key: 'metadata_db_mb', label: 'SQL DB', color: '#A855F7' },
            { key: 'metadata_wal_mb', label: 'SQL WAL', color: '#EC4899' },
            { key: 'nats_mb', label: 'NATS', color: '#3B82F6' }
          ]}
        />
      </div>

      {/* Detailed Layer Inventory Table */}
      <div className="panel">
        <div className="panel-header">
          <div className="panel-title"><span>Detailed Storage Layer Breakdown</span></div>
        </div>
        <div className="table-wrapper">
          <table className="data-table">
            <thead>
              <tr>
                <th>Layer / Directory</th>
                <th className="num">Size (MB)</th>
                <th className="num">Bytes</th>
                <th className="num">Profile Cap (MB)</th>
                <th className="num">Growth (MB/hr)</th>
                <th>Telemetry State</th>
              </tr>
            </thead>
            <tbody>
              {storage.layers.map((l) => (
                <tr key={l.layer}>
                  <td style={{ fontWeight: 700, textTransform: 'uppercase' }}>{l.layer}</td>
                  <td className="num">{l.size_mb.toFixed(3)}</td>
                  <td className="num" style={{ fontFamily: 'var(--font-mono)' }}>{formatNumber(l.size_bytes, 0)}</td>
                  <td className="num">{l.cap_mb != null ? `${l.cap_mb} MB (${l.utilization_pct ?? 0}%)` : 'Unbounded / Host Cap'}</td>
                  <td className="num">
                    {l.growth_mb_per_hr != null ? `${l.growth_mb_per_hr >= 0 ? '+' : ''}${l.growth_mb_per_hr}` : 'Insufficient history'}
                  </td>
                  <td><HealthStatePill status={l.telemetry_state} compact /></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
};
