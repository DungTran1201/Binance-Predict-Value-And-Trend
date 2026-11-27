import React, { useEffect, useRef, useState } from 'react';
import * as THREE from 'three';
import {
  ConnectionWire,
  FACTORY_CONNECTIONS,
  FACTORY_STATIONS,
  FactoryPackageData,
  StationInfo
} from './dataFactoryTypes';
import {
  AnimatedStationHandle,
  buildCargoPackage,
  buildConveyorBelt,
  buildFactoryEnvironment,
  buildStationMachine,
  ConveyorBeltHandle
} from './factory3dBuilders';
import { LiveSymbolUpdate } from '../../context/MarketStreamContext';

interface DataFactory3DProps {
  selectedStationId: string | null;
  selectedPackageId?: string | null;
  onSelectStation: (station: StationInfo) => void;
  onSelectPackage?: (pkg: FactoryPackageData) => void;
  streamStatus: Record<string, any>;
  liveSymbols?: Record<string, LiveSymbolUpdate>;
  wsConnected: boolean;
  reducedMotion?: boolean;
}

function buildLivePackageSnapshot(
  conn: ConnectionWire,
  pkgIdx: number,
  liveSymbols: Record<string, LiveSymbolUpdate>,
  streamStatus: Record<string, any>
): FactoryPackageData {
  const symKeys = Object.keys(liveSymbols);
  const symbol = symKeys.length > 0 ? symKeys[pkgIdx % symKeys.length] : 'BTCUSDT';
  const live = liveSymbols[symbol] || {};
  const nowIso = new Date().toISOString();
  const broker = streamStatus.broker || {};
  const consumer = streamStatus.consumer || {};
  const packageId = `PKG-${conn.fromId.split('_')[1]?.toUpperCase() || '01'}-${pkgIdx + 1}`;

  if (conn.fromId === 'st_01b_futures_mark') {
    const fut = live.futures_mark;
    return {
      packageId,
      conveyorName: conn.conveyorName || 'Futures Derivatives Conveyor',
      fromId: conn.fromId,
      toId: conn.toId,
      pathType: conn.pathType,
      color: conn.color,
      payloadType: 'CanonicalMarkPriceEvent',
      sourceLabel: 'FUTURES',
      symbol,
      timestamp: fut?.event_time || nowIso,
      summary: fut
        ? `Mark $${fut.mark_price.toLocaleString()} • Funding ${(fut.funding_rate * 100).toFixed(4)}%`
        : 'Perpetual Mark Price & Funding Rate (1s)',
      payloadPreview: fut || { event_type: 'markPrice', symbol, status: 'awaiting_tick' }
    };
  }

  if (conn.fromId === 'st_01c_coinbase_ticker') {
    const cbEntry = liveSymbols['BTC-USD'] || liveSymbols.BTCUSD || live;
    const cb = cbEntry.coinbase_ticker;
    return {
      packageId,
      conveyorName: conn.conveyorName || 'Cross-Venue Ticker Conveyor',
      fromId: conn.fromId,
      toId: conn.toId,
      pathType: conn.pathType,
      color: conn.color,
      payloadType: 'CanonicalExchangeTickerEvent',
      sourceLabel: 'COINBASE',
      symbol: cb?.instrument_id || 'BTC-USD',
      timestamp: cb?.event_time || nowIso,
      summary: cb
        ? `${cb.product_id} $${cb.price.toLocaleString()} • Spread ${cb.spread_bps?.toFixed(2) ?? '—'} bps`
        : 'Coinbase Exchange L1 Best Bid/Ask Ticker',
      payloadPreview: cb || { event_type: 'exchangeTicker', venue: 'coinbase', symbol, status: 'awaiting_tick' }
    };
  }

  if (conn.fromId === 'st_01_sources') {
    return {
      packageId,
      conveyorName: conn.conveyorName || 'Spot Ingress Conveyor',
      fromId: conn.fromId,
      toId: conn.toId,
      pathType: conn.pathType,
      color: conn.color,
      payloadType: 'CanonicalAggTradeEvent / Kline',
      sourceLabel: 'SPOT',
      symbol,
      timestamp: live.live_trade_time || nowIso,
      summary:
        live.live_price != null
          ? `Spot $${live.live_price.toLocaleString()} • Qty ${live.live_trade_qty ?? '—'}`
          : 'Binance Spot WebSocket Tick & 1m Bar',
      payloadPreview: {
        symbol,
        price: live.live_price ?? null,
        qty: live.live_trade_qty ?? null,
        vwap: live.live_vwap ?? null,
        kline_1m: live.kline_1m ?? null
      }
    };
  }

  if (conn.fromId === 'st_03_broker') {
    return {
      packageId,
      conveyorName: conn.conveyorName || 'JetStream Pull Conveyor',
      fromId: conn.fromId,
      toId: conn.toId,
      pathType: conn.pathType,
      color: conn.color,
      payloadType: 'JetStream Durable Batch',
      sourceLabel: 'BROKER',
      symbol,
      timestamp: nowIso,
      summary: `Stream Msgs: ${broker.messages ?? 0} • Consumer Lag: ${broker.total_consumer_lag ?? 0}`,
      payloadPreview: {
        stream: broker.stream || 'MARKET_EVENTS',
        messages: broker.messages ?? 0,
        total_consumer_lag: broker.total_consumer_lag ?? 0,
        last_seq: consumer.last_seq ?? 0
      }
    };
  }

  if (conn.fromId === 'st_04_stream_processing' && conn.toId === 'st_06_intelligence') {
    const ana = live.analytics as any;
    return {
      packageId,
      conveyorName: conn.conveyorName || 'O(1) Stream Compute Line',
      fromId: conn.fromId,
      toId: conn.toId,
      pathType: conn.pathType,
      color: conn.color,
      payloadType: 'IncrementalAnalyticsSnapshot',
      sourceLabel: 'ANALYTICS',
      symbol,
      timestamp: nowIso,
      summary: ana
        ? `RSI14: ${ana.rsi_14?.toFixed(2) ?? '—'} • ATR14: ${ana.atr_14?.toFixed(2) ?? '—'}`
        : 'O(1) Rolling Technical & Risk Indicators',
      payloadPreview: ana || { symbol, metrics: ['EMA', 'RSI14', 'MACD', 'ATR14', 'VaR95'] }
    };
  }

  if (conn.fromId === 'st_05_medallion' || conn.fromId === 'st_07_warehouse') {
    return {
      packageId,
      conveyorName: conn.conveyorName || 'Lakehouse / Warehouse Batch',
      fromId: conn.fromId,
      toId: conn.toId,
      pathType: conn.pathType,
      color: conn.color,
      payloadType: conn.payloadType || 'Parquet / DuckDB Snapshot',
      sourceLabel: conn.fromId === 'st_05_medallion' ? 'LAKEHOUSE' : 'WAREHOUSE',
      symbol,
      timestamp: nowIso,
      summary: `${conn.payloadType || 'Columnar Batch'} • ${symbol}`,
      payloadPreview: {
        route: `${conn.fromId} -> ${conn.toId}`,
        format: conn.fromId === 'st_05_medallion' ? 'Apache Parquet + zstd' : 'DuckDB Star Schema',
        symbol
      }
    };
  }

  return {
    packageId,
    conveyorName: conn.conveyorName || 'Factory Conveyor',
    fromId: conn.fromId,
    toId: conn.toId,
    pathType: conn.pathType,
    color: conn.color,
    payloadType: conn.payloadType || 'CanonicalMarketEvent',
    sourceLabel: conn.toId === 'st_08_serving' ? 'GATEWAY' : 'SPOT',
    symbol,
    timestamp: nowIso,
    summary: `${conn.payloadType || 'Event'} (${symbol})`,
    payloadPreview: {
      symbol,
      route: `${conn.fromId} -> ${conn.toId}`,
      live_price: live.live_price ?? null
    }
  };
}

export const DataFactory3D: React.FC<DataFactory3DProps> = ({
  selectedStationId,
  selectedPackageId,
  onSelectStation,
  onSelectPackage,
  streamStatus,
  liveSymbols = {},
  wsConnected,
  reducedMotion = false
}) => {
  const containerRef = useRef<HTMLDivElement>(null);
  const canvasRef = useRef<HTMLCanvasElement>(null);

  const onSelectStationRef = useRef(onSelectStation);
  onSelectStationRef.current = onSelectStation;
  const onSelectPackageRef = useRef(onSelectPackage);
  onSelectPackageRef.current = onSelectPackage;
  const streamStatusRef = useRef(streamStatus);
  streamStatusRef.current = streamStatus;
  const liveSymbolsRef = useRef(liveSymbols);
  liveSymbolsRef.current = liveSymbols;
  const wsConnectedRef = useRef(wsConnected);
  wsConnectedRef.current = wsConnected;
  const reducedMotionRef = useRef(reducedMotion);
  reducedMotionRef.current = reducedMotion;
  const selectedStationIdRef = useRef(selectedStationId);
  selectedStationIdRef.current = selectedStationId;
  const selectedPackageIdRef = useRef(selectedPackageId);
  selectedPackageIdRef.current = selectedPackageId;

  const [hoveredStation, setHoveredStation] = useState<StationInfo | null>(null);
  const [hoveredPackage, setHoveredPackage] = useState<FactoryPackageData | null>(null);

  useEffect(() => {
    const container = containerRef.current;
    const canvas = canvasRef.current;
    if (!container || !canvas) return;

    let width = container.clientWidth || 800;
    let height = container.clientHeight || 550;

    // 1. Scene & Camera
    const scene = new THREE.Scene();
    scene.background = new THREE.Color('#0B0E11');
    scene.fog = new THREE.FogExp2('#0B0E11', 0.012);

    const camera = new THREE.PerspectiveCamera(40, width / height, 0.1, 1000);
    const initialCamPos = new THREE.Vector3(26, 25, 26);
    const targetLookAt = new THREE.Vector3(0, 0, -2);
    camera.position.copy(initialCamPos);
    camera.lookAt(targetLookAt);

    // 2. Renderer
    let renderer: THREE.WebGLRenderer;
    try {
      renderer = new THREE.WebGLRenderer({
        canvas,
        antialias: true,
        alpha: false,
        powerPreference: 'high-performance'
      });
    } catch {
      return;
    }

    renderer.setSize(width, height);
    renderer.setPixelRatio(Math.min(window.devicePixelRatio, 2));
    renderer.toneMapping = THREE.ACESFilmicToneMapping;
    renderer.toneMappingExposure = 1.15;

    // 3. Industrial Lighting
    scene.add(new THREE.AmbientLight('#475569', 1.8));
    const dirLight = new THREE.DirectionalLight('#E2E8F0', 2.4);
    dirLight.position.set(22, 36, 18);
    scene.add(dirLight);
    const fillLight = new THREE.DirectionalLight('#00D8FF', 0.85);
    fillLight.position.set(-22, 16, -15);
    scene.add(fillLight);
    const hubLight = new THREE.PointLight('#FCD535', 1.4, 34);
    hubLight.position.set(0, 5, -8);
    scene.add(hubLight);

    // 4. Factory Environment
    buildFactoryEnvironment(scene);

    // 5. Industrial Station Machines
    const stationHandles: AnimatedStationHandle[] = [];
    const interactiveObjects: THREE.Object3D[] = [];

    FACTORY_STATIONS.forEach((info) => {
      const handle = buildStationMachine(info);
      scene.add(handle.mesh);
      stationHandles.push(handle);
      handle.mesh.traverse((child) => {
        if (child instanceof THREE.Mesh) {
          child.userData.stationInfo = info;
          interactiveObjects.push(child);
        }
      });
    });

    // 6. Conveyor Belts & Clickable Moving Cargo Packages
    const conveyorHandles: ConveyorBeltHandle[] = [];
    interface MovingPackage {
      mesh: THREE.Group;
      conn: ConnectionWire;
      curve: THREE.LineCurve3;
      progress: number;
      speed: number;
      pkgIdx: number;
      packageId: string;
    }
    const movingPackages: MovingPackage[] = [];

    FACTORY_CONNECTIONS.forEach((conn) => {
      const belt = buildConveyorBelt(scene, conn);
      conveyorHandles.push(belt);

      const isBatch = conn.pathType === 'batch';
      const pkgCount = isBatch ? 2 : 3;
      for (let i = 0; i < pkgCount; i++) {
        const pkgMesh = buildCargoPackage(conn.color, isBatch);
        const progress = i / pkgCount;
        const pt = belt.curve.getPoint(progress);
        pkgMesh.position.set(pt.x, pt.y + 0.2, pt.z);
        const packageId = `PKG-${conn.fromId.split('_')[1]?.toUpperCase() || '01'}-${i + 1}`;

        const resolvePkg = () =>
          buildLivePackageSnapshot(conn, i, liveSymbolsRef.current, streamStatusRef.current);

        pkgMesh.traverse((child) => {
          if (child instanceof THREE.Mesh) {
            child.userData.packageResolver = resolvePkg;
            child.userData.packageId = packageId;
            interactiveObjects.push(child);
          }
        });

        scene.add(pkgMesh);
        movingPackages.push({
          mesh: pkgMesh,
          conn,
          curve: belt.curve,
          progress,
          speed: isBatch ? 0.08 : 0.22,
          pkgIdx: i,
          packageId
        });
      }
    });

    // 7. Mouse & Camera Controls
    const raycaster = new THREE.Raycaster();
    const mouse = new THREE.Vector2(-999, -999);
    let isDragging = false;
    let didDragMove = false;
    let prevMouseX = 0;
    let prevMouseY = 0;
    let cameraAngle = Math.PI / 4;
    let cameraRadius = 46;
    let cameraPitch = 0.68;
    const targetCameraLookAt = new THREE.Vector3(0, 0, -2);
    const currentCameraLookAt = new THREE.Vector3(0, 0, -2);

    const onPointerMove = (e: MouseEvent) => {
      const rect = canvas.getBoundingClientRect();
      mouse.x = ((e.clientX - rect.left) / rect.width) * 2 - 1;
      mouse.y = -((e.clientY - rect.top) / rect.height) * 2 + 1;

      if (isDragging) {
        const deltaX = e.clientX - prevMouseX;
        const deltaY = e.clientY - prevMouseY;
        if (Math.abs(deltaX) > 2 || Math.abs(deltaY) > 2) didDragMove = true;
        cameraAngle -= deltaX * 0.006;
        cameraPitch = Math.max(0.22, Math.min(Math.PI / 2.2, cameraPitch + deltaY * 0.005));
        prevMouseX = e.clientX;
        prevMouseY = e.clientY;
      }
    };

    const onPointerDown = (e: MouseEvent) => {
      isDragging = true;
      didDragMove = false;
      prevMouseX = e.clientX;
      prevMouseY = e.clientY;
    };

    const onPointerUp = () => {
      isDragging = false;
    };

    const onClick = (e: MouseEvent) => {
      if (didDragMove) return;
      const rect = canvas.getBoundingClientRect();
      const clickMouse = new THREE.Vector2(
        ((e.clientX - rect.left) / rect.width) * 2 - 1,
        -((e.clientY - rect.top) / rect.height) * 2 + 1
      );
      raycaster.setFromCamera(clickMouse, camera);
      const intersects = raycaster.intersectObjects(interactiveObjects, false);
      if (intersects.length > 0) {
        const hitObj = intersects[0].object;
        const pkgResolver = hitObj.userData.packageResolver as (() => FactoryPackageData) | undefined;
        if (pkgResolver && onSelectPackageRef.current) {
          onSelectPackageRef.current(pkgResolver());
          return;
        }
        const station = hitObj.userData.stationInfo as StationInfo | undefined;
        if (station) {
          onSelectStationRef.current(station);
          targetCameraLookAt.set(station.position[0], station.position[1] + 1, station.position[2]);
        }
      }
    };

    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      cameraRadius = Math.max(18, Math.min(75, cameraRadius + e.deltaY * 0.04));
    };

    canvas.addEventListener('mousemove', onPointerMove);
    canvas.addEventListener('mousedown', onPointerDown);
    window.addEventListener('mouseup', onPointerUp);
    canvas.addEventListener('click', onClick);
    canvas.addEventListener('wheel', onWheel, { passive: false });

    const handleResize = () => {
      if (!container || !renderer) return;
      width = container.clientWidth || 800;
      height = container.clientHeight || 550;
      camera.aspect = width / height;
      camera.updateProjectionMatrix();
      renderer.setSize(width, height);
    };
    const resizeObserver = new ResizeObserver(handleResize);
    resizeObserver.observe(container);

    // 8. Animation Loop
    let animationFrameId: number;
    const clock = new THREE.Clock();

    const animate = () => {
      animationFrameId = requestAnimationFrame(animate);
      const delta = Math.min(clock.getDelta(), 0.1);
      const elapsed = clock.getElapsedTime();

      currentCameraLookAt.lerp(targetCameraLookAt, 0.06);
      camera.position.set(
        currentCameraLookAt.x + cameraRadius * Math.cos(cameraPitch) * Math.sin(cameraAngle),
        currentCameraLookAt.y + cameraRadius * Math.sin(cameraPitch),
        currentCameraLookAt.z + cameraRadius * Math.cos(cameraPitch) * Math.cos(cameraAngle)
      );
      camera.lookAt(currentCameraLookAt);

      // Raycast hover for packages & stations
      raycaster.setFromCamera(mouse, camera);
      const intersects = raycaster.intersectObjects(interactiveObjects, false);
      let hoveredPkgId: string | null = null;
      if (intersects.length > 0 && !isDragging) {
        const hitObj = intersects[0].object;
        const pkgResolver = hitObj.userData.packageResolver as (() => FactoryPackageData) | undefined;
        if (pkgResolver) {
          canvas.style.cursor = 'pointer';
          hoveredPkgId = hitObj.userData.packageId as string;
          setHoveredPackage(pkgResolver());
          setHoveredStation(null);
        } else {
          const hoverStation = hitObj.userData.stationInfo as StationInfo | undefined;
          if (hoverStation) {
            canvas.style.cursor = 'pointer';
            setHoveredStation(hoverStation);
            setHoveredPackage(null);
          }
        }
      } else {
        canvas.style.cursor = isDragging ? 'grabbing' : 'default';
        setHoveredStation(null);
        setHoveredPackage(null);
      }

      const isFlowing = wsConnectedRef.current && !reducedMotionRef.current;

      // Animate stations
      stationHandles.forEach((handle) => {
        const isSelected = handle.info.id === selectedStationIdRef.current;
        const mat = handle.coreMesh.material as THREE.MeshStandardMaterial;
        mat.emissiveIntensity = isSelected ? 0.45 + Math.sin(elapsed * 5) * 0.18 : 0.16;
        handle.mesh.scale.setScalar(isSelected ? 1.05 : 1.0);
        handle.animate(elapsed, delta, isFlowing);
      });

      // Animate moving 3D cargo packages along conveyor belts
      movingPackages.forEach((mp) => {
        if (isFlowing) {
          mp.progress = (mp.progress + mp.speed * delta) % 1.0;
        }
        const pt = mp.curve.getPoint(mp.progress);
        const tangent = mp.curve.getTangent(mp.progress);
        mp.mesh.position.set(pt.x, pt.y + 0.22, pt.z);
        mp.mesh.rotation.y = Math.atan2(tangent.x, tangent.z);

        const isHighlighted =
          mp.packageId === selectedPackageIdRef.current || mp.packageId === hoveredPkgId;
        mp.mesh.scale.setScalar(isHighlighted ? 1.35 : 1.0);
      });

      renderer.render(scene, camera);
    };

    animate();

    return () => {
      cancelAnimationFrame(animationFrameId);
      resizeObserver.disconnect();
      canvas.removeEventListener('mousemove', onPointerMove);
      canvas.removeEventListener('mousedown', onPointerDown);
      window.removeEventListener('mouseup', onPointerUp);
      canvas.removeEventListener('click', onClick);
      canvas.removeEventListener('wheel', onWheel);

      scene.traverse((obj) => {
        if (obj instanceof THREE.Mesh) {
          obj.geometry?.dispose();
          if (Array.isArray(obj.material)) {
            obj.material.forEach((m) => m.dispose());
          } else if (obj.material) {
            obj.material.dispose();
          }
        }
      });
      renderer.dispose();
    };
  }, []);

  return (
    <div
      ref={containerRef}
      style={{
        width: '100%',
        height: '100%',
        position: 'relative',
        overflow: 'hidden',
        background: '#0B0E11'
      }}
    >
      <canvas
        ref={canvasRef}
        style={{ width: '100%', height: '100%', display: 'block', outline: 'none' }}
      />

      {/* Floating Station Hover Card */}
      {hoveredStation && (
        <div
          style={{
            position: 'absolute',
            bottom: '16px',
            left: '16px',
            background: 'rgba(18, 22, 26, 0.94)',
            border: `1px solid ${hoveredStation.color}`,
            borderRadius: '6px',
            padding: '10px 14px',
            pointerEvents: 'none',
            boxShadow: '0 8px 24px rgba(0, 0, 0, 0.6)',
            maxWidth: '300px'
          }}
        >
          <div style={{ display: 'flex', alignItems: 'center', gap: '8px', marginBottom: '4px' }}>
            <span
              style={{
                fontFamily: 'monospace',
                fontSize: '11px',
                padding: '2px 6px',
                borderRadius: '3px',
                background: hoveredStation.color,
                color: '#0B0E11',
                fontWeight: 700
              }}
            >
              {hoveredStation.code}
            </span>
            <span style={{ fontSize: '13px', fontWeight: 600, color: '#EAECEF' }}>
              {hoveredStation.name}
            </span>
          </div>
          <div style={{ fontSize: '11px', color: '#848E9C' }}>{hoveredStation.subtitle}</div>
          <div style={{ fontSize: '10px', color: hoveredStation.color, marginTop: '6px', textTransform: 'uppercase', letterSpacing: '0.05em' }}>
            Click machine to inspect telemetry
          </div>
        </div>
      )}

      {/* Floating Cargo Package Hover Card */}
      {hoveredPackage && (
        <div
          style={{
            position: 'absolute',
            bottom: '16px',
            left: '16px',
            background: 'rgba(18, 22, 26, 0.95)',
            border: `1px solid ${hoveredPackage.color}`,
            borderRadius: '6px',
            padding: '10px 14px',
            pointerEvents: 'none',
            boxShadow: '0 8px 24px rgba(0, 0, 0, 0.65)',
            maxWidth: '330px'
          }}
        >
          <div style={{ display: 'flex', alignItems: 'center', gap: '8px', marginBottom: '4px' }}>
            <span
              style={{
                fontFamily: 'monospace',
                fontSize: '10px',
                padding: '2px 6px',
                borderRadius: '3px',
                background: hoveredPackage.color,
                color: '#0B0E11',
                fontWeight: 700
              }}
            >
              {hoveredPackage.packageId}
            </span>
            <span style={{ fontSize: '12px', fontWeight: 700, color: '#EAECEF' }}>
              {hoveredPackage.conveyorName}
            </span>
          </div>
          <div style={{ fontSize: '11px', color: '#CBD5E1' }}>{hoveredPackage.summary}</div>
          <div style={{ fontSize: '10px', color: hoveredPackage.color, marginTop: '5px', textTransform: 'uppercase', letterSpacing: '0.05em' }}>
            Click package crate to inspect payload
          </div>
        </div>
      )}

      {/* 3D Navigation Controls Hint */}
      <div
        style={{
          position: 'absolute',
          top: '12px',
          right: '12px',
          background: 'rgba(18, 22, 26, 0.78)',
          border: '1px solid #222B35',
          borderRadius: '4px',
          padding: '6px 10px',
          fontSize: '11px',
          color: '#848E9C',
          display: 'flex',
          gap: '10px',
          pointerEvents: 'none'
        }}
      >
        <span>Drag to rotate</span>
        <span>•</span>
        <span>Scroll to zoom</span>
        <span>•</span>
        <span>Click machine or package crate</span>
      </div>
    </div>
  );
};
