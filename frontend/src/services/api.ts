import {
  SymbolInfo,
  MarketDataResponse,
  ForecastRecord,
  ForecastHistoryResponse,
  ModelCard,
  SystemStatus,
  SystemResourcesResponse,
  StreamingStatusResponse,
  DataCatalogItem,
  DLQEventItem,
  IncrementalAnalyticsSnapshot
} from '../types';

const API_BASE = '/api/v1';

function buildQuery(params: Record<string, string | number | boolean | undefined | null>): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== null && value !== '') {
      search.append(key, String(value));
    }
  }
  const qs = search.toString();
  return qs ? `?${qs}` : '';
}

async function fetchJson<T>(url: string, options?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    headers: {
      'Content-Type': 'application/json',
      ...options?.headers
    },
    ...options
  });
  if (!res.ok) {
    let errorDetail = `Request failed (${res.status})`;
    try {
      const err = await res.json();
      errorDetail = err.detail || errorDetail;
    } catch {
      // ignore
    }
    throw new Error(errorDetail);
  }
  return res.json();
}

export function getMarketWebSocketUrl(): string {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${protocol}//${window.location.host}${API_BASE}/ws/market`;
}

export const api = {
  // Market
  getSymbols: (): Promise<SymbolInfo[]> =>
    fetchJson<SymbolInfo[]>(`${API_BASE}/market/symbols`),

  getKlines: (symbol: string, timeframe: string, limit = 200): Promise<MarketDataResponse> =>
    fetchJson<MarketDataResponse>(`${API_BASE}/market/klines?symbol=${symbol}&timeframe=${timeframe}&limit=${limit}`),

  syncMarket: (symbol: string, timeframe: string, lookbackDays = 30) =>
    fetchJson<{ symbol: string; added_candles: number; status: string; message: string }>(
      `${API_BASE}/market/sync`,
      {
        method: 'POST',
        body: JSON.stringify({ symbol, timeframe, lookback_days: lookbackDays })
      }
    ),

  // Streaming & Governance
  getStreamingStatus: (): Promise<StreamingStatusResponse> =>
    fetchJson<StreamingStatusResponse>(`${API_BASE}/streaming/status`),

  getHotSources: (): Promise<{ count: number; active_count: number; total_received: number; sources: any[] }> =>
    fetchJson(`${API_BASE}/streaming/hot-sources`),

  getDLQEvents: (limit = 50): Promise<DLQEventItem[]> =>
    fetchJson<DLQEventItem[]>(`${API_BASE}/streaming/dlq?limit=${limit}`),

  flushStreamingBuffer: (): Promise<{ flushed: number; bronze_records?: number; silver_klines?: number; flush_duration_ms?: number }> =>
    fetchJson(`${API_BASE}/streaming/flush`, { method: 'POST' }),

  replayStreamMessages: (subject = 'market.>', startSeq = 1, maxMsgs = 50): Promise<any> =>
    fetchJson(`${API_BASE}/streaming/replay`, {
      method: 'POST',
      body: JSON.stringify({ subject, start_seq: startSeq, max_msgs: maxMsgs })
    }),

  getCatalog: (layer?: string): Promise<DataCatalogItem[]> => {
    const q = layer ? `?layer=${layer}` : '';
    return fetchJson<DataCatalogItem[]>(`${API_BASE}/governance/catalog${q}`);
  },

  getStreamCheckpoints: (): Promise<any[]> =>
    fetchJson(`${API_BASE}/governance/checkpoints`),

  runRetentionCleanup: (): Promise<any> =>
    fetchJson(`${API_BASE}/governance/retention/run`, { method: 'POST' }),

  // Forecasts
  generateForecast: (symbol: string, timeframe: string, horizonSteps = 6): Promise<ForecastRecord> =>
    fetchJson<ForecastRecord>(`${API_BASE}/forecasts/generate`, {
      method: 'POST',
      body: JSON.stringify({ symbol, timeframe, horizon_steps: horizonSteps })
    }),

  getForecasts: (symbol?: string, status?: string, page = 1, pageSize = 50): Promise<ForecastHistoryResponse> =>
    fetchJson<ForecastHistoryResponse>(
      `${API_BASE}/forecasts${buildQuery({ page, page_size: pageSize, symbol, status })}`
    ),

  reconcileForecasts: () =>
    fetchJson<{ status: string; reconciled_count: number }>(`${API_BASE}/forecasts/reconcile`, {
      method: 'POST'
    }),

  // Model Lab
  getModels: (symbol?: string, timeframe?: string, isActive?: boolean): Promise<ModelCard[]> =>
    fetchJson<ModelCard[]>(
      `${API_BASE}/models${buildQuery({ symbol, timeframe, is_active: isActive })}`
    ),

  trainModel: (symbol: string, timeframe: string, horizonSteps = 6, modelType = 'gradient_boosting', nSplits = 4) =>
    fetchJson<{ model_id: string; is_active: boolean; evaluation: any; feature_importances: Record<string, number> }>(
      `${API_BASE}/models/train`,
      {
        method: 'POST',
        body: JSON.stringify({
          symbol,
          timeframe,
          horizon_steps: horizonSteps,
          model_type: modelType,
          n_splits: nSplits
        })
      }
    ),

  // Pipelines
  getPipelineOverview: (): Promise<any> =>
    fetchJson(`${API_BASE}/pipelines/overview`),

  getPipelineRuns: (symbol?: string, status?: string, limit = 50, offset = 0): Promise<any[]> =>
    fetchJson(`${API_BASE}/pipelines/runs${buildQuery({ limit, offset, symbol, status })}`),

  getPipelineRunDetails: (runId: string): Promise<any> =>
    fetchJson(`${API_BASE}/pipelines/runs/${runId}`),

  triggerPipeline: (
    symbol: string,
    timeframe: string,
    lookbackDays = 30,
    syncMode = false,
    skipNetworkIngest = false
  ) =>
    fetchJson(`${API_BASE}/pipelines/trigger?sync_mode=${syncMode}`, {
      method: 'POST',
      body: JSON.stringify({
        symbol,
        timeframe,
        trigger_type: skipNetworkIngest ? 'RECOMPUTE' : 'MANUAL',
        lookback_days: lookbackDays,
        skip_network_ingest: skipNetworkIngest
      })
    }),

  // Data Quality & Lineage
  getDataQualityOverview: (): Promise<any> =>
    fetchJson(`${API_BASE}/data-quality/overview`),

  getDataQualityRuns: (symbol?: string, status?: string, limit = 50): Promise<any[]> =>
    fetchJson(`${API_BASE}/data-quality/runs${buildQuery({ limit, symbol, status })}`),

  getDataQualityRunDetails: (runId: string): Promise<any> =>
    fetchJson(`${API_BASE}/data-quality/runs/${runId}`),

  evaluateDataQuality: (symbol: string, timeframe: string, limit = 1000) =>
    fetchJson(`${API_BASE}/data-quality/evaluate`, {
      method: 'POST',
      body: JSON.stringify({ symbol, timeframe, limit })
    }),

  getDataLineage: (): Promise<any> =>
    fetchJson(`${API_BASE}/data-quality/lineage`),

  // Data Explorer
  getDatasets: (): Promise<any[]> =>
    fetchJson(`${API_BASE}/data-explorer/datasets`),

  previewDataset: (dataset: string, page = 1, pageSize = 25, symbol?: string, timeframe?: string): Promise<any> =>
    fetchJson(`${API_BASE}/data-explorer/preview${buildQuery({ dataset, page, page_size: pageSize, symbol, timeframe })}`),

  getExportCsvUrl: (dataset: string, symbol?: string, timeframe?: string, limit = 2000): string =>
    `${API_BASE}/data-explorer/export${buildQuery({ dataset, limit, symbol, timeframe })}`,

  // Analytics
  getReturnsDistribution: (symbol: string, timeframe: string, limit = 500): Promise<any> =>
    fetchJson(`${API_BASE}/analytics/returns?symbol=${symbol}&timeframe=${timeframe}&limit=${limit}`),

  getRollingVolatility: (symbol: string, timeframe: string, limit = 500): Promise<any> =>
    fetchJson(`${API_BASE}/analytics/volatility?symbol=${symbol}&timeframe=${timeframe}&limit=${limit}`),

  getDrawdowns: (symbol: string, timeframe: string, limit = 500): Promise<any> =>
    fetchJson(`${API_BASE}/analytics/drawdowns?symbol=${symbol}&timeframe=${timeframe}&limit=${limit}`),

  getCorrelationMatrix: (symbols = 'BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT', timeframe = '1h', limit = 300): Promise<any> =>
    fetchJson(`${API_BASE}/analytics/correlations?symbols=${symbols}&timeframe=${timeframe}&limit=${limit}`),

  getIncrementalAnalytics: (): Promise<{ snapshots: IncrementalAnalyticsSnapshot[] }> =>
    fetchJson(`${API_BASE}/analytics/incremental`),

  // MLflow Tracking & Experiments
  getTrackingStatus: (): Promise<any> =>
    fetchJson(`${API_BASE}/models/tracking-status`),

  getExperiments: (symbol?: string): Promise<any[]> =>
    fetchJson(`${API_BASE}/models/experiments${buildQuery({ symbol })}`),

  // System & Monitoring
  getSystemStatus: (): Promise<SystemStatus> =>
    fetchJson<SystemStatus>(`${API_BASE}/system/status`),

  getSystemResources: (): Promise<SystemResourcesResponse> =>
    fetchJson<SystemResourcesResponse>(`${API_BASE}/system/resources`),

  getMonitoringOverview: (filters?: { venue?: string; market_type?: string; instrument_id?: string }): Promise<any> =>
    fetchJson(`${API_BASE}/monitoring/overview${buildQuery(filters || {})}`),

  getMonitoringHistory: (minutes = 60, limit = 180, source: 'auto' | 'memory' | 'sql' = 'auto'): Promise<any> =>
    fetchJson(`${API_BASE}/monitoring/history${buildQuery({ minutes, limit, source })}`),

  getMonitoringReliability: (filters?: { venue?: string; market_type?: string; instrument_id?: string }): Promise<any> =>
    fetchJson(`${API_BASE}/monitoring/reliability${buildQuery(filters || {})}`),

  getMonitoringAlerts: (filters?: { severity?: string; category?: string; limit?: number }): Promise<any> =>
    fetchJson(`${API_BASE}/monitoring/alerts${buildQuery(filters || {})}`)
};
