import React from 'react';
import {
  CheckCircle2,
  AlertTriangle,
  XCircle,
  RefreshCw,
  Clock,
  MinusCircle
} from 'lucide-react';
import { TelemetryHistoryPoint } from '../../types';

export const healthColor = (status?: string | null): string => {
  switch ((status || '').toUpperCase()) {
    case 'HEALTHY':
    case 'OK':
    case 'ALIVE':
    case 'ACTIVE':
    case 'COMPLETE':
    case 'PASSED':
    case 'COMMITTED':
      return '#0ECB81';
    case 'RECOVERING':
    case 'RUNNING':
    case 'INFO':
      return '#00D8FF';
    case 'DEGRADED':
    case 'STALE':
    case 'WARNING':
    case 'PARTIAL':
    case 'PENDING_SCAN':
      return '#FCD535';
    case 'CRITICAL':
    case 'FAILED':
    case 'ERROR':
      return '#F6465D';
    default:
      return '#848E9C';
  }
};

export const HealthStatePill: React.FC<{ status?: string | null; compact?: boolean }> = ({
  status,
  compact = false
}) => {
  const norm = (status || 'UNAVAILABLE').toUpperCase();
  const color = healthColor(norm);
  let Icon = MinusCircle;
  if (norm === 'HEALTHY' || norm === 'OK' || norm === 'ALIVE' || norm === 'PASSED') Icon = CheckCircle2;
  else if (norm === 'RECOVERING' || norm === 'RUNNING') Icon = RefreshCw;
  else if (norm === 'STALE') Icon = Clock;
  else if (norm === 'DEGRADED' || norm === 'WARNING') Icon = AlertTriangle;
  else if (norm === 'CRITICAL' || norm === 'FAILED') Icon = XCircle;

  return (
    <span
      style={{
        display: 'inline-flex',
        alignItems: 'center',
        gap: '5px',
        padding: compact ? '2px 7px' : '3px 10px',
        borderRadius: '4px',
        fontSize: compact ? '10px' : '11px',
        fontFamily: 'var(--font-mono)',
        fontWeight: 700,
        color,
        background: `${color}1F`,
        border: `1px solid ${color}55`,
        letterSpacing: '0.03em'
      }}
    >
      <Icon size={compact ? 11 : 12} className={norm === 'RECOVERING' ? 'spin' : ''} />
      <span>{norm}</span>
    </span>
  );
};

export const UtilizationBar: React.FC<{
  label: string;
  value?: number | null;
  max?: number | null;
  unit?: string;
  pctOverride?: number | null;
  warnPct?: number;
  critPct?: number;
  subtitle?: string;
}> = ({
  label,
  value,
  max,
  unit = '',
  pctOverride,
  warnPct = 80,
  critPct = 95,
  subtitle
}) => {
  const pct =
    pctOverride != null
      ? Math.max(0, Math.min(100, pctOverride))
      : value != null && max != null && max > 0
      ? Math.max(0, Math.min(100, (value / max) * 100))
      : null;

  const barColor =
    pct == null
      ? '#475569'
      : pct >= critPct
      ? '#F6465D'
      : pct >= warnPct
      ? '#FCD535'
      : '#0ECB81';

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '5px' }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline', fontSize: '12px' }}>
        <span style={{ color: '#EAECEF', fontWeight: 600 }}>{label}</span>
        <span style={{ fontFamily: 'var(--font-mono)', color: '#B7BDC6', fontSize: '11px' }}>
          {value != null ? `${value}${unit}` : 'UNAVAILABLE'}
          {max != null ? ` / ${max}${unit}` : ''}
          {pct != null ? ` (${pct.toFixed(1)}%)` : ''}
        </span>
      </div>
      <div
        style={{
          height: '8px',
          background: '#1E252E',
          borderRadius: '4px',
          position: 'relative',
          overflow: 'hidden'
        }}
      >
        <div
          style={{
            width: `${pct ?? 0}%`,
            height: '100%',
            background: barColor,
            transition: 'width 0.25s ease'
          }}
        />
        <div
          title={`Warning ${warnPct}%`}
          style={{
            position: 'absolute',
            left: `${warnPct}%`,
            top: 0,
            bottom: 0,
            width: '1px',
            background: 'rgba(252, 213, 53, 0.6)'
          }}
        />
      </div>
      {subtitle && <div style={{ fontSize: '11px', color: '#848E9C' }}>{subtitle}</div>}
    </div>
  );
};

export interface ChartSeriesDef {
  key: keyof TelemetryHistoryPoint;
  label: string;
  color: string;
}

export const TelemetryLineChart: React.FC<{
  title: string;
  points: TelemetryHistoryPoint[];
  series: ChartSeriesDef[];
  unit?: string;
  warnLine?: number;
  fixedMax?: number;
  emptyMessage?: string;
}> = ({
  title,
  points,
  series,
  unit = '',
  warnLine,
  fixedMax,
  emptyMessage = 'Awaiting telemetry samples (collected periodically by background sampler).'
}) => {
  const width = 520;
  const height = 148;
  const padL = 38;
  const padR = 12;
  const padT = 12;
  const padB = 22;
  const plotW = width - padL - padR;
  const plotH = height - padT - padB;

  if (!points || points.length < 2) {
    return (
      <div className="panel" style={{ padding: '14px 16px' }}>
        <div style={{ fontSize: '12px', fontWeight: 700, color: '#EAECEF', marginBottom: '8px' }}>{title}</div>
        <div
          style={{
            height: '120px',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            color: '#848E9C',
            fontSize: '12px',
            border: '1px dashed #222B35',
            borderRadius: '6px',
            padding: '12px',
            textAlign: 'center'
          }}
        >
          {emptyMessage}
        </div>
      </div>
    );
  }

  let yMax = fixedMax ?? 0;
  if (fixedMax == null) {
    for (const pt of points) {
      for (const s of series) {
        const v = Number(pt[s.key] ?? 0);
        if (Number.isFinite(v) && v > yMax) yMax = v;
      }
    }
    if (warnLine != null && warnLine > yMax) yMax = warnLine;
    yMax = yMax > 0 ? yMax * 1.15 : 10;
  }

  const xAt = (idx: number) => padL + (idx / Math.max(1, points.length - 1)) * plotW;
  const yAt = (val: number) => padT + plotH - Math.min(1, Math.max(0, val / yMax)) * plotH;

  const latest = points[points.length - 1];
  const firstTime = points[0]?.sampled_at ? new Date(points[0].sampled_at).toLocaleTimeString() : '—';
  const lastTime = latest?.sampled_at ? new Date(latest.sampled_at).toLocaleTimeString() : '—';

  return (
    <div className="panel" style={{ padding: '14px 16px' }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '8px', flexWrap: 'wrap', gap: '6px' }}>
        <span style={{ fontSize: '12px', fontWeight: 700, color: '#EAECEF' }}>{title}</span>
        <div style={{ display: 'flex', gap: '10px', flexWrap: 'wrap' }}>
          {series.map((s) => (
            <span key={String(s.key)} style={{ fontSize: '11px', fontFamily: 'var(--font-mono)', color: s.color }}>
              ● {s.label}: {Number(latest[s.key] ?? 0).toFixed(1)}{unit}
            </span>
          ))}
        </div>
      </div>

      <svg viewBox={`0 0 ${width} ${height}`} style={{ width: '100%', height: '148px', display: 'block' }}>
        {[0, 0.5, 1].map((frac) => {
          const y = padT + plotH * (1 - frac);
          const lbl = (yMax * frac).toFixed(yMax >= 100 ? 0 : 1);
          return (
            <g key={frac}>
              <line x1={padL} y1={y} x2={width - padR} y2={y} stroke="#1E252E" strokeWidth="1" />
              <text x={padL - 5} y={y + 3} textAnchor="end" fill="#848E9C" fontSize="9" fontFamily="monospace">
                {lbl}
              </text>
            </g>
          );
        })}

        {warnLine != null && warnLine <= yMax && (
          <line
            x1={padL}
            y1={yAt(warnLine)}
            x2={width - padR}
            y2={yAt(warnLine)}
            stroke="#FCD535"
            strokeDasharray="4 3"
            strokeWidth="1"
          />
        )}

        {series.map((s) => {
          const d = points
            .map((pt, i) => `${i === 0 ? 'M' : 'L'}${xAt(i).toFixed(1)},${yAt(Number(pt[s.key] ?? 0)).toFixed(1)}`)
            .join(' ');
          return <path key={String(s.key)} d={d} fill="none" stroke={s.color} strokeWidth="2" />;
        })}

        <text x={padL} y={height - 4} fill="#848E9C" fontSize="9" fontFamily="monospace">{firstTime}</text>
        <text x={width - padR} y={height - 4} textAnchor="end" fill="#848E9C" fontSize="9" fontFamily="monospace">{lastTime}</text>
      </svg>
    </div>
  );
};
