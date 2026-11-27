import React from 'react';
import { X, Package, ArrowRight, Radio } from 'lucide-react';
import { FactoryPackageData, FACTORY_STATIONS, StationInfo } from './dataFactoryTypes';

interface PackageInspectorProps {
  pkg: FactoryPackageData;
  onClose: () => void;
  onSelectStation: (station: StationInfo) => void;
}

export const PackageInspector: React.FC<PackageInspectorProps> = ({
  pkg,
  onClose,
  onSelectStation
}) => {
  const fromStation = FACTORY_STATIONS.find((s) => s.id === pkg.fromId);
  const toStation = FACTORY_STATIONS.find((s) => s.id === pkg.toId);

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
        zIndex: 22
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
                background: pkg.color,
                color: '#0B0E11',
                display: 'inline-flex',
                alignItems: 'center',
                gap: '4px'
              }}
            >
              <Package size={12} />
              {pkg.packageId}
            </span>
            <span
              style={{
                fontSize: '10px',
                fontFamily: 'monospace',
                padding: '2px 6px',
                borderRadius: '3px',
                background: 'rgba(14, 203, 129, 0.15)',
                color: '#0ECB81',
                fontWeight: 700
              }}
            >
              {pkg.sourceLabel}
            </span>
          </div>
          <h3 style={{ fontSize: '15px', fontWeight: 700, color: '#EAECEF', margin: 0 }}>
            {pkg.conveyorName}
          </h3>
          <p style={{ fontSize: '11px', color: '#848E9C', margin: '2px 0 0', fontFamily: 'monospace' }}>
            {pkg.payloadType} • {pkg.symbol}
          </p>
        </div>

        <button
          onClick={onClose}
          aria-label="Close package inspector"
          style={{
            background: 'none',
            border: 'none',
            color: '#848E9C',
            cursor: 'pointer',
            padding: '4px',
            borderRadius: '4px'
          }}
        >
          <X size={18} />
        </button>
      </div>

      {/* Body */}
      <div style={{ flex: 1, overflowY: 'auto', padding: '16px 20px', display: 'flex', flexDirection: 'column', gap: '14px' }}>
        {/* Conveyor Route */}
        <div
          style={{
            background: '#161E27',
            border: '1px solid #222B35',
            borderRadius: '6px',
            padding: '10px 12px'
          }}
        >
          <div style={{ fontSize: '10px', color: '#848E9C', textTransform: 'uppercase', fontWeight: 700, marginBottom: '6px' }}>
            Conveyor Route
          </div>
          <div style={{ display: 'flex', alignItems: 'center', gap: '8px', flexWrap: 'wrap' }}>
            {fromStation && (
              <button
                onClick={() => onSelectStation(fromStation)}
                style={{
                  background: '#12161A',
                  border: `1px solid ${fromStation.color}`,
                  color: '#EAECEF',
                  borderRadius: '4px',
                  padding: '4px 8px',
                  fontSize: '11px',
                  fontFamily: 'monospace',
                  cursor: 'pointer'
                }}
              >
                {fromStation.code}
              </button>
            )}
            <ArrowRight size={14} color={pkg.color} />
            {toStation && (
              <button
                onClick={() => onSelectStation(toStation)}
                style={{
                  background: '#12161A',
                  border: `1px solid ${toStation.color}`,
                  color: '#EAECEF',
                  borderRadius: '4px',
                  padding: '4px 8px',
                  fontSize: '11px',
                  fontFamily: 'monospace',
                  cursor: 'pointer'
                }}
              >
                {toStation.code}
              </button>
            )}
            <span style={{ fontSize: '10px', color: '#848E9C', marginLeft: 'auto', fontFamily: 'monospace' }}>
              {pkg.pathType.toUpperCase()}
            </span>
          </div>
        </div>

        {/* Summary */}
        <div
          style={{
            background: '#161E27',
            border: '1px solid #222B35',
            borderRadius: '6px',
            padding: '10px 12px'
          }}
        >
          <div style={{ fontSize: '10px', color: '#848E9C', textTransform: 'uppercase', fontWeight: 700, marginBottom: '4px' }}>
            Package Contents Summary
          </div>
          <div style={{ fontSize: '13px', fontWeight: 600, color: '#EAECEF' }}>{pkg.summary}</div>
          <div style={{ fontSize: '10px', color: '#848E9C', marginTop: '4px', fontFamily: 'monospace', display: 'flex', alignItems: 'center', gap: '5px' }}>
            <Radio size={11} color="#0ECB81" />
            Captured: {pkg.timestamp}
          </div>
        </div>

        {/* JSON Payload */}
        <div>
          <div style={{ fontSize: '10px', color: '#848E9C', textTransform: 'uppercase', fontWeight: 700, marginBottom: '6px' }}>
            Canonical Payload Snapshot
          </div>
          <pre
            style={{
              margin: 0,
              padding: '12px',
              background: '#0B0E11',
              border: '1px solid #222B35',
              borderRadius: '6px',
              color: '#00D8FF',
              fontSize: '11px',
              fontFamily: 'monospace',
              overflowX: 'auto',
              lineHeight: '1.5'
            }}
          >
            {JSON.stringify(pkg.payloadPreview, null, 2)}
          </pre>
        </div>
      </div>
    </div>
  );
};
