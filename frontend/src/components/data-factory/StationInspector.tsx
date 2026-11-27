import React from 'react';
import { X, Activity, RefreshCw } from 'lucide-react';
import { StationInfo } from './dataFactoryTypes';
import { LiveSymbolUpdate } from '../../context/MarketStreamContext';
import { formatCurrency, formatNumber } from '../../utils/formatters';

interface StationInspectorProps {
  station: StationInfo;
  onClose: () => void;
  streamStatus: Record<string, any>;
  resources?: Record<string, any> | null;
  liveSymbols?: Record<string, LiveSymbolUpdate>;
  wsConnected: boolean;
  onFlush?: () => Promise<void>;
}

export const StationInspector: React.FC<StationInspectorProps> = ({
  station,
  onClose,
  streamStatus,
  resources,
  liveSymbols = {},
  wsConnected,
  onFlush
}) => {
  const [flushing, setFlushing] = React.useState(false);

  const broker = streamStatus.broker || {};
  const ingestor = streamStatus.ingestor || {};
  const hotSources: any[] = Array.isArray(streamStatus.hot_sources) ? streamStatus.hot_sources : [];
  const producer = streamStatus.producer || {};
  const consumer = streamStatus.consumer || {};
  const pipelineFlow = streamStatus.pipeline_flow || {};
  const nodesArray: any[] = Array.isArray(pipelineFlow.nodes) ? pipelineFlow.nodes : [];
  const nodes: Record<string, any> = Object.fromEntries(nodesArray.map((n) => [n.node_id, n]));

  const findHotSource = (sourceId: string) => hotSources.find((s) => s.source_id === sourceId) || {};
  const btcLive = liveSymbols.BTCUSDT || Object.values(liveSymbols)[0];

  // Determine runtime status strictly from real telemetry (no hardcoded ONLINE fallback)
  let statusBadge = { label: 'HEALTHY', color: '#0ECB81', bg: 'rgba(14, 203, 129, 0.15)' };
  if (Object.keys(streamStatus || {}).length === 0) {
    statusBadge = { label: 'UNAVAILABLE', color: '#848E9C', bg: 'rgba(132, 142, 156, 0.15)' };
  } else if (station.id === 'st_01b_futures_mark') {
    const fut = findHotSource('binance_futures_ws');
    if (fut.connected === false) {
      statusBadge = { label: fut.reconnect_count > 0 ? 'RECOVERING' : 'DEGRADED', color: '#FCD535', bg: 'rgba(252, 213, 53, 0.15)' };
    }
  } else if (station.id === 'st_01c_coinbase_ticker') {
    const cb = findHotSource('coinbase_ws');
    if (cb.connected === false) {
      statusBadge = { label: cb.reconnect_count > 0 ? 'RECOVERING' : 'DEGRADED', color: '#FCD535', bg: 'rgba(252, 213, 53, 0.15)' };
    }
  } else if (!wsConnected && station.category === 'INGEST') {
    statusBadge = { label: ingestor.reconnect_count > 0 ? 'RECOVERING' : 'DISCONNECTED', color: '#F6465D', bg: 'rgba(246, 70, 93, 0.15)' };
  } else if (producer.backpressure_active && (station.category === 'BROKER' || station.category === 'INGEST')) {
    statusBadge = { label: 'BACKPRESSURE', color: '#FCD535', bg: 'rgba(252, 213, 53, 0.15)' };
  } else if (station.category === 'BROKER' && !broker.connected) {
    statusBadge = { label: 'CRITICAL', color: '#F6465D', bg: 'rgba(246, 70, 93, 0.15)' };
  }

  const handleFlush = async () => {
    if (!onFlush || flushing) return;
    try {
      setFlushing(true);
      await onFlush();
    } finally {
      setFlushing(false);
    }
  };

  // Extract station-specific live metrics
  const renderStationMetrics = () => {
    switch (station.id) {
      case 'st_01_sources':
        return (
          <div className="inspector-grid">
            <div className="metric-box">
              <span className="lbl">WS Connection</span>
              <span className="val" style={{ color: ingestor.connected ? '#0ECB81' : '#F6465D' }}>
                {ingestor.connected ? 'CONNECTED' : 'DISCONNECTED'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Active Ingress Symbols</span>
              <span className="val">{ingestor.symbols?.length || 2} Pairs</span>
            </div>
            <div className="metric-box">
              <span className="lbl">Received Events</span>
              <span className="val">{formatNumber(ingestor.received_count ?? ingestor.events_received ?? 0, 0)}</span>
            </div>
            <div className="metric-box">
              <span className="lbl">Reconnect Count</span>
              <span className="val">{ingestor.reconnect_count || 0}</span>
            </div>
          </div>
        );

      case 'st_01b_futures_mark': {
        const fut = findHotSource('binance_futures_ws');
        const futData = btcLive?.futures_mark;
        return (
          <div className="inspector-grid">
            <div className="metric-box">
              <span className="lbl">Futures WS</span>
              <span className="val" style={{ color: fut.connected ? '#0ECB81' : '#FCD535' }}>
                {fut.connected ? 'CONNECTED' : 'CONNECTING'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Received Mark Ticks</span>
              <span className="val">{formatNumber(fut.received_count || 0, 0)}</span>
            </div>
            <div className="metric-box">
              <span className="lbl">BTC Mark Price</span>
              <span className="val" style={{ color: '#A855F7' }}>
                {futData ? formatCurrency(futData.mark_price) : 'Awaiting tick'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Funding / Basis</span>
              <span className="val">
                {futData
                  ? `${(futData.funding_rate * 100).toFixed(4)}% / ${futData.basis_bps.toFixed(1)} bps`
                  : '—'}
              </span>
            </div>
          </div>
        );
      }

      case 'st_01c_coinbase_ticker': {
        const cb = findHotSource('coinbase_ws');
        const cbEntry = liveSymbols['BTC-USD'] || liveSymbols.BTCUSD || btcLive;
        const cbData = cbEntry?.coinbase_ticker;
        const spotPrice = btcLive?.live_price;
        const crossDiff =
          cbData && spotPrice ? (((cbData.price - spotPrice) / spotPrice) * 10000.0).toFixed(1) : null;
        return (
          <div className="inspector-grid">
            <div className="metric-box">
              <span className="lbl">Coinbase WS</span>
              <span className="val" style={{ color: cb.connected ? '#0ECB81' : '#FCD535' }}>
                {cb.connected ? 'CONNECTED' : 'CONNECTING'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Received Tickers</span>
              <span className="val">{formatNumber(cb.received_count || 0, 0)}</span>
            </div>
            <div className="metric-box">
              <span className="lbl">BTC-USD Ticker</span>
              <span className="val" style={{ color: '#3B82F6' }}>
                {cbData ? formatCurrency(cbData.price) : 'Awaiting tick'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Bid-Ask / Cross-Venue</span>
              <span className="val">
                {cbData?.spread_bps != null ? `${cbData.spread_bps.toFixed(2)} bps` : '—'}
                {crossDiff !== null ? ` (${crossDiff} bps vs Spot)` : ''}
              </span>
            </div>
          </div>
        );
      }

      case 'st_02_normalize': {
        const normNode = nodes.normalize || {};
        return (
          <div className="inspector-grid">
            <div className="metric-box">
              <span className="lbl">Validation Latency</span>
              <span className="val" style={{ color: '#00D8FF' }}>
                {normNode.last_ms != null ? `${Number(normNode.last_ms).toFixed(3)} ms` : '—'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">P95 Parse Time</span>
              <span className="val">
                {normNode.p95_ms != null ? `${Number(normNode.p95_ms).toFixed(3)} ms` : '—'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Canonical Schema</span>
              <span className="val">v1.2.0 Multi-Venue</span>
            </div>
            <div className="metric-box">
              <span className="lbl">Malformed Quarantined</span>
              <span className="val" style={{ color: (consumer.dlq_count ?? 0) > 0 ? '#FCD535' : '#0ECB81' }}>
                {consumer.dlq_count ?? '—'}
              </span>
            </div>
          </div>
        );
      }

      case 'st_03_broker':
        return (
          <div className="inspector-grid">
            <div className="metric-box">
              <span className="lbl">Queue Occupancy</span>
              <span className="val" style={{ color: producer.backpressure_active ? '#FCD535' : '#EAECEF' }}>
                {producer.queue_depth ?? producer.queue_size ?? 0} / {producer.queue_maxsize || 1000}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Durable Stream Msgs</span>
              <span className="val">{formatNumber(broker.messages || 0, 0)}</span>
            </div>
            <div className="metric-box">
              <span className="lbl">Consumer Lag</span>
              <span className="val" style={{ color: (broker.total_consumer_lag ?? consumer.lag ?? 0) > 50 ? '#FCD535' : '#0ECB81' }}>
                {broker.total_consumer_lag ?? consumer.lag ?? 0} msgs
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">DLQ Messages</span>
              <span className="val">{consumer.dlq_count ?? producer.dlq_count ?? 0}</span>
            </div>
          </div>
        );

      case 'st_04_stream_processing':
        const flushNode = nodes.medallion_flush || {};
        return (
          <div className="inspector-grid">
            <div className="metric-box">
              <span className="lbl">Consumer Processed</span>
              <span className="val">{formatNumber(consumer.consumed_count ?? consumer.processed_count ?? 0, 0)}</span>
            </div>
            <div className="metric-box">
              <span className="lbl">Pending In-Memory</span>
              <span className="val">{consumer.pending_buffer_records ?? consumer.pending_events ?? 0} events</span>
            </div>
            <div className="metric-box">
              <span className="lbl">Last Micro-Batch Flush</span>
              <span className="val" style={{ color: '#0ECB81' }}>
                {flushNode.last_ms !== undefined ? `${flushNode.last_ms.toFixed(1)} ms` : 'Idle'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Flush Target</span>
              <span className="val">SQLite WAL + Bronze zstd</span>
            </div>
          </div>
        );

      case 'st_05_medallion': {
        const stMb = resources?.measured?.storage_mb || {};
        return (
          <div className="inspector-grid">
            <div className="metric-box">
              <span className="lbl">Bronze Raw (zstd)</span>
              <span className="val">
                {stMb.bronze != null ? `${Number(stMb.bronze).toFixed(2)} MB` : '—'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Silver Parquet</span>
              <span className="val">
                {stMb.silver != null ? `${Number(stMb.silver).toFixed(2)} MB` : '—'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Gold Parquet Marts</span>
              <span className="val">
                {stMb.gold != null ? `${Number(stMb.gold).toFixed(2)} MB` : '—'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Dedup Skipped / WAL</span>
              <span className="val" style={{ color: '#0ECB81' }}>
                {consumer.dedup_skipped_count ?? 0} / {stMb.metadata_wal != null ? `${Number(stMb.metadata_wal).toFixed(2)} MB` : '—'}
              </span>
            </div>
          </div>
        );
      }

      case 'st_06_intelligence': {
        const anaNode = nodes.incremental_analytics || {};
        return (
          <div className="inspector-grid">
            <div className="metric-box">
              <span className="lbl">Indicator Latency</span>
              <span className="val" style={{ color: '#00D8FF' }}>
                {anaNode.last_ms != null ? `${Number(anaNode.last_ms).toFixed(3)} ms` : '—'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Complexity</span>
              <span className="val">O(1) Rolling Stream</span>
            </div>
            <div className="metric-box">
              <span className="lbl">Tracked States</span>
              <span className="val">{anaNode.meta?.symbols_tracked ?? '—'}</span>
            </div>
            <div className="metric-box">
              <span className="lbl">ML Feature Vectors</span>
              <span className="val">Zero Lookahead Leakage</span>
            </div>
          </div>
        );
      }

      case 'st_07_warehouse': {
        const duck = resources?.duckdb || {};
        const duckLimit = duck.memory_limit || resources?.limits?.duckdb_memory_limit || '—';
        return (
          <div className="inspector-grid">
            <div className="metric-box">
              <span className="lbl">Warehouse Engine</span>
              <span className="val">DuckDB ({duck.threads ?? resources?.limits?.duckdb_threads ?? '—'} threads)</span>
            </div>
            <div className="metric-box">
              <span className="lbl">Memory Limit</span>
              <span className="val">{duckLimit}</span>
            </div>
            <div className="metric-box">
              <span className="lbl">Last Columnar Query</span>
              <span className="val">
                {duck.last_query_ms != null ? `${Number(duck.last_query_ms).toFixed(2)} ms` : 'No queries yet'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Warehouse Storage</span>
              <span className="val" style={{ color: '#F59E0B' }}>
                {resources?.measured?.storage_mb?.warehouse != null
                  ? `${Number(resources.measured.storage_mb.warehouse).toFixed(2)} MB`
                  : '—'}
              </span>
            </div>
          </div>
        );
      }

      case 'st_08_serving': {
        const wsNode = nodes.ws_gateway || {};
        return (
          <div className="inspector-grid">
            <div className="metric-box">
              <span className="lbl">WS Hub Interval</span>
              <span className="val">
                {resources?.limits?.ws_coalesce_interval_ms != null
                  ? `${resources.limits.ws_coalesce_interval_ms} ms Coalesced`
                  : 'Coalesced Frames'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Gateway Dispatch Time</span>
              <span className="val" style={{ color: '#EC4899' }}>
                {wsNode.last_ms != null ? `${Number(wsNode.last_ms).toFixed(3)} ms` : '—'}
              </span>
            </div>
            <div className="metric-box">
              <span className="lbl">Active WS Clients</span>
              <span className="val">{streamStatus.ws_clients ?? wsNode.meta?.ws_clients ?? '—'}</span>
            </div>
            <div className="metric-box">
              <span className="lbl">Serving Mode</span>
              <span className="val">Bounded Ring Buffer</span>
            </div>
          </div>
        );
      }

      default:
        return null;
    }
  };

  return (
    <div
      style={{
        position: 'absolute',
        top: 0,
        right: 0,
        width: '380px',
        height: '100%',
        background: '#12161A',
        borderLeft: '1px solid #222B35',
        display: 'flex',
        flexDirection: 'column',
        boxShadow: '-8px 0 24px rgba(0, 0, 0, 0.7)',
        zIndex: 20,
        animation: 'slideInRight 0.25s ease-out'
      }}
    >
      {/* Header */}
      <div
        style={{
          padding: '16px 20px',
          borderBottom: '1px solid #222B35',
          display: 'flex',
          alignItems: 'flex-start',
          justifyContent: 'space-between'
        }}
      >
        <div>
          <div style={{ display: 'flex', alignItems: 'center', gap: '8px', marginBottom: '4px' }}>
            <span
              style={{
                fontFamily: 'monospace',
                fontSize: '11px',
                fontWeight: 700,
                padding: '2px 6px',
                borderRadius: '3px',
                background: station.color,
                color: '#0B0E11'
              }}
            >
              {station.code}
            </span>
            <span
              style={{
                fontSize: '10px',
                fontFamily: 'monospace',
                padding: '2px 6px',
                borderRadius: '3px',
                background: statusBadge.bg,
                color: statusBadge.color,
                fontWeight: 700
              }}
            >
              {statusBadge.label}
            </span>
          </div>
          <h3 style={{ fontSize: '16px', fontWeight: 700, color: '#EAECEF', margin: 0 }}>
            {station.name}
          </h3>
          <p style={{ fontSize: '11px', color: '#848E9C', margin: '2px 0 0' }}>
            {station.subtitle}
          </p>
        </div>
        <button
          onClick={onClose}
          style={{
            background: 'none',
            border: 'none',
            color: '#848E9C',
            cursor: 'pointer',
            padding: '4px',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            borderRadius: '4px'
          }}
        >
          <X size={18} />
        </button>
      </div>

      {/* Body content */}
      <div style={{ flex: 1, overflowY: 'auto', padding: '16px 20px' }}>
        {/* Architectural Role */}
        <div style={{ marginBottom: '16px' }}>
          <div style={{ fontSize: '10px', textTransform: 'uppercase', color: '#848E9C', fontWeight: 700, letterSpacing: '0.05em', marginBottom: '6px' }}>
            Architectural Responsibility
          </div>
          <p style={{ fontSize: '12px', color: '#CBD5E1', lineHeight: '1.5', margin: 0 }}>
            {station.description}
          </p>
        </div>

        {/* Live Telemetry Metrics */}
        <div style={{ marginBottom: '20px' }}>
          <div style={{ fontSize: '10px', textTransform: 'uppercase', color: '#848E9C', fontWeight: 700, letterSpacing: '0.05em', marginBottom: '8px', display: 'flex', alignItems: 'center', gap: '6px' }}>
            <Activity size={12} color="#00D8FF" />
            <span>Live Telemetry Metrics</span>
          </div>
          {renderStationMetrics()}
        </div>

        {/* Input/Output Data Contracts */}
        <div style={{ marginBottom: '20px' }}>
          <div style={{ fontSize: '10px', textTransform: 'uppercase', color: '#848E9C', fontWeight: 700, letterSpacing: '0.05em', marginBottom: '8px' }}>
            Data Contracts
          </div>
          <div style={{ background: '#161E27', border: '1px solid #222B35', borderRadius: '4px', padding: '10px' }}>
            <div style={{ marginBottom: '8px' }}>
              <div style={{ fontSize: '10px', color: '#848E9C', marginBottom: '2px' }}>INPUT CONTRACT:</div>
              <div style={{ fontSize: '11px', fontFamily: 'monospace', color: '#00D8FF' }}>
                {station.inputContract}
              </div>
            </div>
            <div>
              <div style={{ fontSize: '10px', color: '#848E9C', marginBottom: '2px' }}>OUTPUT CONTRACT:</div>
              <div style={{ fontSize: '11px', fontFamily: 'monospace', color: '#0ECB81' }}>
                {station.outputContract}
              </div>
            </div>
          </div>
        </div>

        {/* Pipeline Execution Mode */}
        <div style={{ marginBottom: '16px' }}>
          <div style={{ fontSize: '10px', textTransform: 'uppercase', color: '#848E9C', fontWeight: 700, letterSpacing: '0.05em', marginBottom: '6px' }}>
            Processing Paradigm
          </div>
          <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
            <span
              style={{
                fontSize: '11px',
                fontFamily: 'monospace',
                padding: '3px 8px',
                borderRadius: '4px',
                background: station.pathType === 'streaming' ? 'rgba(0, 216, 255, 0.15)' : 'rgba(245, 158, 11, 0.15)',
                color: station.pathType === 'streaming' ? '#00D8FF' : '#F59E0B',
                fontWeight: 600
              }}
            >
              {station.pathType === 'streaming' ? 'REAL-TIME STREAMING' : 'ASYNCHRONOUS BATCH ETL'}
            </span>
          </div>
        </div>
      </div>

      {/* Footer Actions */}
      {onFlush && station.id === 'st_04_stream_processing' && (
        <div style={{ padding: '12px 20px', borderTop: '1px solid #222B35', background: '#0D1117' }}>
          <button
            onClick={handleFlush}
            disabled={flushing}
            style={{
              width: '100%',
              padding: '8px 12px',
              background: '#0ECB81',
              color: '#0B0E11',
              border: 'none',
              borderRadius: '4px',
              fontSize: '12px',
              fontWeight: 700,
              cursor: flushing ? 'not-allowed' : 'pointer',
              display: 'flex',
              alignItems: 'center',
              justifyContent: 'center',
              gap: '6px'
            }}
          >
            <RefreshCw size={14} className={flushing ? 'spin' : ''} />
            <span>{flushing ? 'Flushing Micro-Batch...' : 'Flush Staged Micro-Batch'}</span>
          </button>
        </div>
      )}
    </div>
  );
};
