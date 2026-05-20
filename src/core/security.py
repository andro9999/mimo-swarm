"""Security module — access control, audit logging, and rate limiting."""

from __future__ import annotations

import hashlib
import hmac
import logging
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Deque, Dict, List, Optional, Set

logger = logging.getLogger(__name__)


class Permission(Enum):
    """Agent permissions."""
    READ = "read"
    WRITE = "write"
    EXECUTE = "execute"
    ADMIN = "admin"
    SPAWN = "spawn"
    KILL = "kill"


class AuditAction(Enum):
    """Auditable actions."""
    AGENT_SPAWN = "agent_spawn"
    AGENT_KILL = "agent_kill"
    TASK_DISPATCH = "task_dispatch"
    TASK_COMPLETE = "task_complete"
    MESSAGE_SEND = "message_send"
    PERMISSION_CHANGE = "permission_change"
    CONFIG_CHANGE = "config_change"
    SECURITY_VIOLATION = "security_violation"
    RATE_LIMIT = "rate_limit"
    ACCESS_DENIED = "access_denied"


@dataclass
class AuditEntry:
    """Audit log entry."""
    id: int
    action: AuditAction
    agent_id: str
    timestamp: float = field(default_factory=time.time)
    details: Dict[str, Any] = field(default_factory=dict)
    success: bool = True
    ip_address: Optional[str] = None


@dataclass
class RateLimitRule:
    """Rate limiting rule."""
    max_requests: int = 100
    window_seconds: float = 60.0
    burst_size: int = 10


class SecurityManager:
    """Security manager for the MiMo Swarm system.

    Features:
    - Role-based access control (RBAC)
    - Rate limiting per agent
    - Audit logging
    - Anomaly detection
    - API key management
    """

    def __init__(self):
        self._permissions: Dict[str, Set[Permission]] = defaultdict(set)
        self._rate_limits: Dict[str, RateLimitRule] = {}
        self._request_windows: Dict[str, Deque[float]] = defaultdict(deque)
        self._audit_log: List[AuditEntry] = []
        self._audit_counter: int = 0
        self._api_keys: Dict[str, Dict[str, Any]] = {}
        self._blocked_agents: Set[str] = set()
        self._anomaly_scores: Dict[str, float] = defaultdict(float)
        self._security_handlers: List[Callable] = []

    # --- Access Control ---

    def grant_permission(self, agent_id: str, permission: Permission) -> None:
        """Grant a permission to an agent."""
        self._permissions[agent_id].add(permission)
        self._audit(AuditAction.PERMISSION_CHANGE, agent_id, {
            "action": "grant",
            "permission": permission.value,
        })

    def revoke_permission(self, agent_id: str, permission: Permission) -> None:
        """Revoke a permission from an agent."""
        self._permissions[agent_id].discard(permission)
        self._audit(AuditAction.PERMISSION_CHANGE, agent_id, {
            "action": "revoke",
            "permission": permission.value,
        })

    def has_permission(self, agent_id: str, permission: Permission) -> bool:
        """Check if an agent has a specific permission."""
        if agent_id in self._blocked_agents:
            return False
        if Permission.ADMIN in self._permissions.get(agent_id, set()):
            return True
        return permission in self._permissions.get(agent_id, set())

    def check_access(self, agent_id: str, action: AuditAction) -> bool:
        """Check if an agent is allowed to perform an action."""
        if agent_id in self._blocked_agents:
            self._audit(AuditAction.ACCESS_DENIED, agent_id, {"action": action.value}, success=False)
            return False

        # Check rate limit
        if not self._check_rate_limit(agent_id):
            self._audit(AuditAction.RATE_LIMIT, agent_id, {"action": action.value}, success=False)
            self._update_anomaly_score(agent_id, 0.1)
            return False

        return True

    # --- Rate Limiting ---

    def set_rate_limit(
        self,
        agent_id: str,
        max_requests: int = 100,
        window_seconds: float = 60.0,
        burst_size: int = 10,
    ) -> None:
        """Set rate limit for an agent."""
        self._rate_limits[agent_id] = RateLimitRule(
            max_requests=max_requests,
            window_seconds=window_seconds,
            burst_size=burst_size,
        )

    def _check_rate_limit(self, agent_id: str) -> bool:
        """Check if an agent is within rate limits."""
        rule = self._rate_limits.get(agent_id)
        if not rule:
            return True

        now = time.time()
        window = self._request_windows[agent_id]

        # Clean old entries
        while window and window[0] < now - rule.window_seconds:
            window.popleft()

        if len(window) >= rule.max_requests:
            return False

        window.append(now)
        return True

    # --- Audit Logging ---

    def _audit(
        self,
        action: AuditAction,
        agent_id: str,
        details: Dict[str, Any],
        success: bool = True,
    ) -> None:
        """Record an audit log entry."""
        self._audit_counter += 1
        entry = AuditEntry(
            id=self._audit_counter,
            action=action,
            agent_id=agent_id,
            details=details,
            success=success,
        )
        self._audit_log.append(entry)

        # Trim old entries
        if len(self._audit_log) > 100000:
            self._audit_log = self._audit_log[-50000:]

    def log_action(
        self,
        action: AuditAction,
        agent_id: str,
        details: Optional[Dict[str, Any]] = None,
        success: bool = True,
    ) -> None:
        """Public method to log an action."""
        self._audit(action, agent_id, details or {}, success)

    def get_audit_log(
        self,
        agent_id: Optional[str] = None,
        action: Optional[AuditAction] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        """Query audit log with optional filters."""
        entries = self._audit_log

        if agent_id:
            entries = [e for e in entries if e.agent_id == agent_id]
        if action:
            entries = [e for e in entries if e.action == action]

        return [
            {
                "id": e.id,
                "action": e.action.value,
                "agent_id": e.agent_id,
                "timestamp": e.timestamp,
                "details": e.details,
                "success": e.success,
            }
            for e in entries[-limit:]
        ]

    # --- Anomaly Detection ---

    def _update_anomaly_score(self, agent_id: str, delta: float) -> None:
        """Update anomaly score for an agent."""
        self._anomaly_scores[agent_id] += delta
        score = self._anomaly_scores[agent_id]

        if score >= 1.0:
            self._block_agent(agent_id, f"Anomaly score exceeded threshold ({score:.2f})")

    def _block_agent(self, agent_id: str, reason: str) -> None:
        """Block an agent due to security concerns."""
        self._blocked_agents.add(agent_id)
        self._audit(AuditAction.SECURITY_VIOLATION, agent_id, {"reason": reason})
        logger.warning(f"[Security] BLOCKED agent {agent_id}: {reason}")

        for handler in self._security_handlers:
            try:
                handler({"event": "agent_blocked", "agent_id": agent_id, "reason": reason})
            except Exception as e:
                logger.error(f"[Security] Handler error: {e}")

    def unblock_agent(self, agent_id: str) -> None:
        self._blocked_agents.discard(agent_id)
        self._anomaly_scores[agent_id] = 0.0

    def add_security_handler(self, handler: Callable) -> None:
        self._security_handlers.append(handler)

    # --- API Keys ---

    def create_api_key(
        self,
        agent_id: str,
        name: str,
        permissions: Optional[List[Permission]] = None,
    ) -> str:
        """Create an API key for an agent."""
        raw = f"{agent_id}:{name}:{time.time()}"
        key = hashlib.sha256(raw.encode()).hexdigest()[:32]

        self._api_keys[key] = {
            "agent_id": agent_id,
            "name": name,
            "permissions": [p.value for p in (permissions or [Permission.READ])],
            "created_at": time.time(),
            "last_used": None,
        }

        return key

    def validate_api_key(self, key: str) -> Optional[Dict[str, Any]]:
        """Validate an API key and return its metadata."""
        entry = self._api_keys.get(key)
        if entry:
            entry["last_used"] = time.time()
            return entry
        return None

    def revoke_api_key(self, key: str) -> bool:
        return self._api_keys.pop(key, None) is not None

    # --- Query ---

    def get_blocked_agents(self) -> List[str]:
        return list(self._blocked_agents)

    def get_anomaly_scores(self) -> Dict[str, float]:
        return dict(self._anomaly_scores)

    def get_stats(self) -> Dict[str, Any]:
        return {
            "total_permissions_granted": sum(len(p) for p in self._permissions.values()),
            "total_audit_entries": len(self._audit_log),
            "blocked_agents": len(self._blocked_agents),
            "active_api_keys": len(self._api_keys),
            "rate_limited_agents": len(self._rate_limits),
            "anomaly_flagged": sum(1 for s in self._anomaly_scores.values() if s > 0.5),
        }
