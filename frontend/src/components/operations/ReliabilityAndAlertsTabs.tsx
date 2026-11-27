import React, { useState } from 'react';
import { ShieldCheck, AlertTriangle, RotateCcw, CheckCircle2, FileWarning } from 'lucide-react';
import { MonitoringOverviewResponse } from '../../types';
import { formatDateTime, formatNumber, formatRelativeTime } from '../../utils/formatters';
import { HealthStatePill } from './ObservabilityPrimitives';
import { DataQualityLineage } from '../../views/DataQualityLineage';

interface Props {
  overview: MonitoringOverviewResponse;
}

export const ReliabilityRecoveryWorkspace: React.FC<Props> = ({ overview }) => {
  const { reliability } = overview;
  const {
    stream_checkpoints,
    sync_checkpoints,
    deduplication,
    batches,
    manifests,
    dlq,
    gaps,
    staging_orphans,
    recovery
  } = reliability;

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '16px' }}>
      {/* Top Reliability KPIs */}
      <div className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">Persistent Dedup (SQL / LRU)</span>
            <ShieldCheck size={15} color="#0ECB81" />
          </div>
          <div className="kpi-value" style={{ fontSize: '1.15rem' }}>
            {formatNumber(deduplication.persistent_total, 0)} / {formatNumber(deduplication.in_memory_skipped, 0)}
          </div>
          <div className="kpi-subtext">
            {deduplication.scopes.length} active venue/instrument dedup scopes
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">Batch Commits &amp; Failures</span>
            <CheckCircle2 size={15} color={batches.commit_failure_count > 0 ? '#F6465D' : '#0ECB81'} />
          </div>
          <div className="kpi-value" style={{ fontSize: '1.15rem' }}>
            {batches.status_counts.COMMITTED || 0} OK / {batches.failed_count + batches.commit_failure_count} Fail
          </div>
          <div className="kpi-subtext">
            Incomplete/Prepared: {batches.incomplete_count} • Last Commit: {batches.last_commit_at ? formatRelativeTime(batches.last_commit_at) : '—'}
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">DLQ &amp; Recovery Ops</span>
            <RotateCcw size={15} color={dlq.quarantined > 0 ? '#FCD535' : '#00D8FF'} />
          </div>
          <div className="kpi-value" style={{ fontSize: '1.15rem' }}>
            {dlq.quarantined} Quarantined / {dlq.replayed} Replayed
          </div>
          <div className="kpi-subtext">
            Batch State: {recovery.last_batch_state} • Last Recovery: {recovery.last_recovery_at ? formatRelativeTime(recovery.last_recovery_at) : 'None recorded'}
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span className="kpi-label">Data Gaps &amp; Staging Orphans</span>
            <FileWarning size={15} color={gaps.total_detected_gaps > 0 || staging_orphans.count > 0 ? '#FCD535' : '#0ECB81'} />
          </div>
          <div className="kpi-value" style={{ fontSize: '1.15rem' }}>
            {gaps.total_detected_gaps} Gaps / {staging_orphans.count} Staging Files
          </div>
          <div className="kpi-subtext">
            {gaps.active_backfills.length > 0 ? `${gaps.active_backfills.length} active backfills running` : 'No active backfills'}
          </div>
        </div>
      </div>

      {/* Multi-Venue Stream Checkpoints */}
      <div className="panel">
        <div className="panel-header">
          <div className="panel-title"><span>Multi-Venue Stream Consumer Checkpoints</span></div>
          <span className="badge badge-neutral">{stream_checkpoints.length} streams</span>
        </div>
        {stream_checkpoints.length === 0 ? (
          <div className="empty-state">No durable consumer checkpoints committed yet.</div>
        ) : (
          <div className="table-wrapper">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Consumer</th>
                  <th>Venue / Market</th>
                  <th>Instrument</th>
                  <th>Stream</th>
                  <th className="num">Last Seq</th>
                  <th className="num">Processed</th>
                  <th className="num">Errors</th>
                  <th>Status</th>
                  <th>Event Time</th>
                </tr>
              </thead>
              <tbody>
                {stream_checkpoints.map((cp) => (
                  <tr key={cp.id}>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>{cp.consumer_name}</td>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>{cp.venue} / {cp.market_type}</td>
                    <td style={{ fontWeight: 700, color: '#EAECEF' }}>{cp.instrument_id}</td>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>{cp.stream_type}</td>
                    <td className="num">{formatNumber(cp.last_stream_seq, 0)}</td>
                    <td className="num">{formatNumber(cp.processed_count, 0)}</td>
                    <td className="num" style={{ color: cp.error_count > 0 ? '#F6465D' : undefined }}>{cp.error_count}</td>
                    <td><HealthStatePill status={cp.status} compact /></td>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>
                      {cp.last_event_time ? formatDateTime(cp.last_event_time) : '—'}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {/* Sync Checkpoints & Active Manifests */}
      <div className="grid-2-cols">
        <div className="panel">
          <div className="panel-header">
            <div className="panel-title"><span>Sync Checkpoints &amp; Gap Healing</span></div>
          </div>
          {sync_checkpoints.length === 0 ? (
            <div className="empty-state">No REST backfill checkpoints found.</div>
          ) : (
            <div className="table-wrapper">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Venue / Inst</th>
                    <th>TF</th>
                    <th className="num">Candles</th>
                    <th className="num">Gaps</th>
                    <th>Completeness</th>
                  </tr>
                </thead>
                <tbody>
                  {sync_checkpoints.map((sc) => (
                    <tr key={`${sc.venue}-${sc.market_type}-${sc.instrument_id || sc.symbol}-${sc.timeframe}`}>
                      <td><strong>{sc.venue}/{sc.instrument_id || sc.symbol}</strong></td>
                      <td style={{ fontFamily: 'var(--font-mono)' }}>{sc.timeframe}</td>
                      <td className="num">{formatNumber(sc.total_candles, 0)}</td>
                      <td className="num" style={{ color: sc.detected_gaps_count > 0 ? '#F6465D' : '#0ECB81' }}>
                        {sc.detected_gaps_count}
                      </td>
                      <td><HealthStatePill status={sc.completeness_status || sc.last_sync_status} compact /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>

        <div className="panel">
          <div className="panel-header">
            <div className="panel-title"><span>Active Lake Manifests &amp; Staging Audit</span></div>
          </div>
          {manifests.length === 0 ? (
            <div className="empty-state">No LakeSnapshot manifests recorded yet.</div>
          ) : (
            <div className="table-wrapper">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Dataset</th>
                    <th className="num">Ver</th>
                    <th className="num">Files</th>
                    <th className="num">Rows</th>
                    <th>Published</th>
                  </tr>
                </thead>
                <tbody>
                  {manifests.map((m) => (
                    <tr key={m.snapshot_id}>
                      <td style={{ fontWeight: 700 }}>{m.dataset_id}</td>
                      <td className="num">v{m.version_seq}</td>
                      <td className="num">{m.total_files}</td>
                      <td className="num">{formatNumber(m.total_rows, 0)}</td>
                      <td style={{ fontSize: '11px', color: '#848E9C' }}>
                        {m.published_at ? formatRelativeTime(m.published_at) : '—'}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}

          {staging_orphans.count > 0 && (
            <div style={{ marginTop: '12px', fontSize: '11px', color: '#FCD535', padding: '8px 10px', background: 'rgba(252,213,53,0.08)', borderRadius: '4px' }}>
              Detected {staging_orphans.count} staging/spool files: {staging_orphans.items.map((x) => `${x.scope}/${x.name}`).join(', ')}
            </div>
          )}
        </div>
      </div>

      {/* Recent Batch Ledger */}
      <div className="panel">
        <div className="panel-header">
          <div className="panel-title"><span>Recent Batch Commit Ledger</span></div>
        </div>
        {batches.recent.length === 0 ? (
          <div className="empty-state">No batch ledger entries recorded yet.</div>
        ) : (
          <div className="table-wrapper">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Batch Type</th>
                  <th>Producer</th>
                  <th>Symbol / TF</th>
                  <th className="num">Received</th>
                  <th className="num">Written</th>
                  <th>Status</th>
                  <th>Created</th>
                </tr>
              </thead>
              <tbody>
                {batches.recent.map((b) => (
                  <tr key={b.batch_id}>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>{b.batch_type}</td>
                    <td>{b.producer_name}</td>
                    <td style={{ fontFamily: 'var(--font-mono)' }}>{b.symbol || 'MULTI'} {b.timeframe ? `/ ${b.timeframe}` : ''}</td>
                    <td className="num">{b.records_received}</td>
                    <td className="num">{b.records_written}</td>
                    <td><HealthStatePill status={b.status} compact /></td>
                    <td style={{ fontSize: '11px', color: '#848E9C' }}>{formatDateTime(b.created_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
};

export const AlertsAndQualityWorkspace: React.FC<Props> = ({ overview }) => {
  const [severityFilter, setSeverityFilter] = useState<'ALL' | 'CRITICAL' | 'WARNING' | 'INFO'>('ALL');
  const [showFullDqLineage, setShowFullDqLineage] = useState(false);
  const { alerts, alert_history, data_quality, health, streaming } = overview;

  if (showFullDqLineage) {
    return (
      <div style={{ display: 'flex', flexDirection: 'column', gap: '12px' }}>
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
          <span style={{ fontSize: '12px', color: '#848E9C' }}>Viewing Interactive 13-Rule Data Quality &amp; Lineage Matrix</span>
          <button className="btn btn-secondary btn-sm" onClick={() => setShowFullDqLineage(false)}>
            Back to Unified Alerts &amp; Quality Summary
          </button>
        </div>
        <DataQualityLineage />
      </div>
    );
  }

  const visibleAlerts = severityFilter === 'ALL' ? alerts : alerts.filter((a) => a.severity === severityFilter);

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '16px' }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', flexWrap: 'wrap', gap: '8px' }}>
        <div style={{ display: 'flex', gap: '6px' }}>
          {(['ALL', 'CRITICAL', 'WARNING', 'INFO'] as const).map((sev) => (
            <button
              key={sev}
              className={`btn btn-sm ${severityFilter === sev ? 'btn-primary' : 'btn-secondary'}`}
              onClick={() => setSeverityFilter(sev)}
            >
              {sev} ({sev === 'ALL' ? health.alert_counts.total : health.alert_counts[sev.toLowerCase() as 'critical' | 'warning' | 'info']})
            </button>
          ))}
        </div>
        <button className="btn btn-secondary btn-sm" onClick={() => setShowFullDqLineage(true)}>
          Open Full DQ Runs &amp; Lineage Explorer
        </button>
      </div>

      {/* Data Quality Scorecard */}
      <div className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-header"><span className="kpi-label">DQ Pass Rate</span></div>
          <div className="kpi-value" style={{ color: '#0ECB81' }}>
            {data_quality?.pass_rate_pct != null ? `${Number(data_quality.pass_rate_pct).toFixed(1)}%` : '—'}
          </div>
          <div className="kpi-subtext">
            Total Runs: {data_quality?.total_runs ?? 0} • Latest: {data_quality?.latest_status || 'UNPOPULATED'}
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-header"><span className="kpi-label">Rule Suite Coverage</span></div>
          <div className="kpi-value">{data_quality?.total_rules ?? 13} Rules</div>
          <div className="kpi-subtext">
            Includes Provenance (DQ-PRV-01), Quote Currency (DQ-CUR-01), Price Validity (DQ-FIN-01)
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-header"><span className="kpi-label">Duplicates Prevented</span></div>
          <div className="kpi-value">{formatNumber(overview.reliability.deduplication.persistent_total, 0)}</div>
          <div className="kpi-subtext">
            In-memory skipped: {formatNumber(overview.reliability.deduplication.in_memory_skipped, 0)}
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-header"><span className="kpi-label">Malformed / Unhealed Gaps</span></div>
          <div className="kpi-value">
            {overview.reliability.dlq.quarantined} / {overview.reliability.gaps.total_detected_gaps}
          </div>
          <div className="kpi-subtext">
            Freshness streams tracked: {streaming.freshness.length}
          </div>
        </div>
      </div>

      {/* Active Alerts Table */}
      <div className="panel">
        <div className="panel-header">
          <div className="panel-title">
            <AlertTriangle size={16} color="var(--accent-yellow)" />
            <span>Active System, Streaming, Resource &amp; DQ Alerts</span>
          </div>
        </div>
        {visibleAlerts.length === 0 ? (
          <div className="empty-state">No active alerts for severity filter "{severityFilter}".</div>
        ) : (
          <div className="table-wrapper">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Severity</th>
                  <th>Category / Component</th>
                  <th>Scope</th>
                  <th>Condition &amp; Cause</th>
                  <th>Actual vs Threshold</th>
                  <th>Detected</th>
                </tr>
              </thead>
              <tbody>
                {visibleAlerts.map((a) => (
                  <tr key={`${a.alert_id}-${a.instrument_id || 'global'}`}>
                    <td><HealthStatePill status={a.severity} compact /></td>
                    <td>
                      <div style={{ fontWeight: 700, color: '#EAECEF' }}>{a.category}</div>
                      <div style={{ fontSize: '11px', fontFamily: 'var(--font-mono)', color: '#848E9C' }}>{a.component}</div>
                    </td>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>
                      {a.venue || 'platform'}{a.instrument_id ? ` / ${a.instrument_id}` : ''}
                    </td>
                    <td>
                      <div style={{ fontWeight: 600, color: '#EAECEF' }}>{a.title}</div>
                      <div style={{ fontSize: '11px', color: '#848E9C' }}>{a.probable_cause}</div>
                    </td>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>
                      <div style={{ color: '#EAECEF' }}>{a.actual_value}</div>
                      <div style={{ color: '#848E9C' }}>Target: {a.threshold}</div>
                    </td>
                    <td style={{ fontSize: '11px', color: '#848E9C' }}>{formatDateTime(a.detected_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {/* Incident Transition History */}
      <div className="panel">
        <div className="panel-header">
          <div className="panel-title"><span>Recent Alert Transitions (Bounded Ring Buffer)</span></div>
        </div>
        {alert_history.length === 0 ? (
          <div className="empty-state">No alert state transitions recorded during current uptime.</div>
        ) : (
          <div className="table-wrapper">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Severity</th>
                  <th>Alert ID</th>
                  <th>Title</th>
                  <th>Actual</th>
                  <th>Detected</th>
                </tr>
              </thead>
              <tbody>
                {alert_history.slice(0, 20).map((h, idx) => (
                  <tr key={`${h.alert_id}-${idx}`}>
                    <td><HealthStatePill status={h.severity} compact /></td>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>{h.alert_id}</td>
                    <td>{h.title}</td>
                    <td style={{ fontFamily: 'var(--font-mono)', fontSize: '11px' }}>{h.actual_value}</td>
                    <td style={{ fontSize: '11px', color: '#848E9C' }}>{formatDateTime(h.detected_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
};
