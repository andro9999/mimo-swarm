"""Real-time monitoring, metrics collection, and alerting system."""

from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Deque, Dict, List, Optional

logger = logging.getLogger(__name__)


class AlertSeverity(Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


@dataclass
class Alert:
    """System alert."""
    id: str
    severity: AlertSeverity
    source: str
    message: str
    timestamp: float = field(default_factory=time.time)
    acknowledged: bool = False
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class MetricPoint:
    """Single metric data point."""
    name: str
    value: float
    labels: Dict[str, str] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)


class Monitor:
    """Real-time monitoring system with metrics, alerts, and dashboards.

    Features:
    - Time-series metrics with configurable retention
    - Threshold-based alerting
    - Health score calculation
    - Resource utilization tracking
    """

    def __init__(self, retention_seconds: int = 3600, alert_threshold: int = 100):
        self._metrics: Dict[str, Deque[MetricPoint]] = defaultdict(
            lambda: deque(maxlen=10000)
        )
        self._alerts: List[Alert] = []
        self._alert_thresholds: Dict[str, Dict[str, float]] = {}
        self._alert_handlers: List[Callable] = []
        self._retention = retention_seconds
        self._alert_threshold = alert_threshold
        self._health_scores: Dict[str, float] = {}
        self._start_time = time.time()

    # --- Metrics ---

    def record(self, name: str, value: float, labels: Optional[Dict[str, str]] = None) -> None:
        """Record a metric data point."""
        point = MetricPoint(name=name, value=value, labels=labels or {})
        self._metrics[name].append(point)

        # Check thresholds
        self._check_thresholds(name, value)

    def increment(self, name: str, amount: float = 1.0, labels: Optional[Dict[str, str]] = None) -> None:
        """Increment a counter metric."""
        current = self.get_latest(name) or 0
        self.record(name, current + amount, labels)

    def gauge(self, name: str, value: float, labels: Optional[Dict[str, str]] = None) -> None:
        """Set a gauge metric."""
        self.record(name, value, labels)

    def get_latest(self, name: str) -> Optional[float]:
        """Get the latest value for a metric."""
        points = self._metrics.get(name)
        return points[-1].value if points else None

    def get_series(self, name: str, last_n: int = 100) -> List[Dict[str, Any]]:
        """Get recent metric values as time series."""
        points = list(self._metrics.get(name, []))[-last_n:]
        return [
            {"value": p.value, "timestamp": p.timestamp, "labels": p.labels}
            for p in points
        ]

    def get_avg(self, name: str, window_seconds: float = 60) -> Optional[float]:
        """Get average value over a time window."""
        points = list(self._metrics.get(name, []))
        cutoff = time.time() - window_seconds
        recent = [p.value for p in points if p.timestamp >= cutoff]
        return sum(recent) / len(recent) if recent else None

    def get_percentile(self, name: str, percentile: float = 95) -> Optional[float]:
        """Get percentile value for a metric."""
        points = list(self._metrics.get(name, []))
        if not points:
            return None
        values = sorted(p.value for p in points)
        idx = int(len(values) * percentile / 100)
        return values[min(idx, len(values) - 1)]

    # --- Alerting ---

    def set_threshold(
        self,
        metric_name: str,
        warning: Optional[float] = None,
        error: Optional[float] = None,
        critical: Optional[float] = None,
    ) -> None:
        """Set alert thresholds for a metric."""
        self._alert_thresholds[metric_name] = {
            k: v for k, v in {
                "warning": warning,
                "error": error,
                "critical": critical,
            }.items() if v is not None
        }

    def add_alert_handler(self, handler: Callable) -> None:
        """Register an alert handler."""
        self._alert_handlers.append(handler)

    def _check_thresholds(self, name: str, value: float) -> None:
        """Check if a metric value exceeds thresholds."""
        thresholds = self._alert_thresholds.get(name)
        if not thresholds:
            return

        severity = None
        if thresholds.get("critical") and value >= thresholds["critical"]:
            severity = AlertSeverity.CRITICAL
        elif thresholds.get("error") and value >= thresholds["error"]:
            severity = AlertSeverity.ERROR
        elif thresholds.get("warning") and value >= thresholds["warning"]:
            severity = AlertSeverity.WARNING

        if severity:
            self._create_alert(severity, name, f"Metric '{name}' = {value} exceeds {severity.value} threshold")

    def _create_alert(self, severity: AlertSeverity, source: str, message: str) -> None:
        """Create and dispatch an alert."""
        alert = Alert(
            id=f"alert-{len(self._alerts)}",
            severity=severity,
            source=source,
            message=message,
        )
        self._alerts.append(alert)
        logger.warning(f"[Monitor] ALERT [{severity.value}] {source}: {message}")

        for handler in self._alert_handlers:
            try:
                handler(alert)
            except Exception as e:
                logger.error(f"[Monitor] Alert handler error: {e}")

    def acknowledge_alert(self, alert_id: str) -> bool:
        for alert in self._alerts:
            if alert.id == alert_id:
                alert.acknowledged = True
                return True
        return False

    def get_active_alerts(self) -> List[Dict[str, Any]]:
        return [
            {
                "id": a.id,
                "severity": a.severity.value,
                "source": a.source,
                "message": a.message,
                "timestamp": a.timestamp,
                "acknowledged": a.acknowledged,
            }
            for a in self._alerts
            if not a.acknowledged
        ]

    # --- Health Scoring ---

    def update_health_score(self, component: str, score: float) -> None:
        """Update health score for a component (0.0 to 1.0)."""
        self._health_scores[component] = max(0.0, min(1.0, score))

    def get_system_health(self) -> Dict[str, Any]:
        """Get overall system health."""
        if not self._health_scores:
            return {"overall": 1.0, "components": {}, "status": "healthy"}

        avg_health = sum(self._health_scores.values()) / len(self._health_scores)
        unhealthy = [c for c, s in self._health_scores.items() if s < 0.5]

        status = "healthy"
        if avg_health < 0.3:
            status = "critical"
        elif avg_health < 0.6:
            status = "degraded"
        elif avg_health < 0.8:
            status = "warning"

        return {
            "overall": round(avg_health, 3),
            "components": {k: round(v, 3) for k, v in self._health_scores.items()},
            "unhealthy_components": unhealthy,
            "status": status,
            "active_alerts": len([a for a in self._alerts if not a.acknowledged]),
        }

    # --- Dashboard ---

    def get_dashboard(self) -> Dict[str, Any]:
        """Generate a dashboard snapshot."""
        uptime = time.time() - self._start_time
        return {
            "uptime_seconds": round(uptime, 1),
            "total_metrics": len(self._metrics),
            "total_data_points": sum(len(v) for v in self._metrics.values()),
            "total_alerts": len(self._alerts),
            "active_alerts": len([a for a in self._alerts if not a.acknowledged]),
            "health": self.get_system_health(),
            "metric_names": list(self._metrics.keys()),
        }

    def get_metric_names(self) -> List[str]:
        return list(self._metrics.keys())

    def get_stats(self) -> Dict[str, Any]:
        return {
            "tracked_metrics": len(self._metrics),
            "total_data_points": sum(len(v) for v in self._metrics.values()),
            "total_alerts": len(self._alerts),
            "active_alerts": len([a for a in self._alerts if not a.acknowledged]),
            "alert_handlers": len(self._alert_handlers),
            "thresholds_configured": len(self._alert_thresholds),
        }
