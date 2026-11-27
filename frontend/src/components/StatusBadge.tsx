import React from 'react';

export type StatusVariant =
  | 'ONLINE'
  | 'HEALTHY'
  | 'SUCCESS'
  | 'PASS'
  | 'COMPLETED'
  | 'RECONCILED'
  | 'SYNCHRONIZED'
  | 'DEGRADED'
  | 'WARNING'
  | 'AWAITING_DATA'
  | 'PARTIAL'
  | 'STALE'
  | 'RECOVERING'
  | 'OFFLINE'
  | 'FAILED'
  | 'ERROR'
  | 'CRITICAL'
  | 'RUNNING'
  | 'PENDING'
  | 'INFO'
  | 'UNAVAILABLE';

interface StatusBadgeProps {
  status: StatusVariant | string;
  label?: string;
  pulse?: boolean;
  title?: string;
  className?: string;
}

export const StatusBadge: React.FC<StatusBadgeProps> = ({
  status,
  label,
  pulse = false,
  title,
  className = ''
}) => {
  const normStatus = (status || '').toUpperCase();

  let variantClass = 'badge-neutral';
  if (['HEALTHY', 'ONLINE', 'SUCCESS', 'PASS', 'COMPLETED', 'RECONCILED', 'SYNCHRONIZED'].includes(normStatus)) {
    variantClass = 'badge-success';
  } else if (['DEGRADED', 'WARNING', 'AWAITING_DATA', 'PARTIAL', 'STALE'].includes(normStatus)) {
    variantClass = 'badge-warning';
  } else if (['OFFLINE', 'FAILED', 'ERROR', 'CRITICAL'].includes(normStatus)) {
    variantClass = 'badge-danger';
  } else if (['RECOVERING', 'RUNNING', 'PENDING', 'INFO'].includes(normStatus)) {
    variantClass = 'badge-info';
  }

  const displayLabel = label || normStatus;

  return (
    <div className={`status-badge ${variantClass} ${className}`} title={title || displayLabel}>
      {pulse && <div className="pulse-dot" />}
      <span>{displayLabel}</span>
    </div>
  );
};

export default StatusBadge;
