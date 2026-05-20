"""Base Agent class with lifecycle hooks for MiMo Swarm."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger(__name__)


class AgentState(Enum):
    """Agent lifecycle states."""
    IDLE = "idle"
    RUNNING = "running"
    PAUSED = "paused"
    ERROR = "error"
    TERMINATED = "terminated"


class AgentCapability(Enum):
    """Agent capability types for load balancer matching."""
    EXECUTE = "execute"
    ANALYZE = "analyze"
    MONITOR = "monitor"
    OPTIMIZE = "optimize"
    SECURE = "secure"
    REPORT = "report"
    HEAL = "heal"
    COORDINATE = "coordinate"
    SCOUT = "scout"
    CUSTOM = "custom"


@dataclass
class AgentMetrics:
    """Runtime metrics for an agent."""
    tasks_completed: int = 0
    tasks_failed: int = 0
    avg_latency_ms: float = 0.0
    total_tokens_consumed: int = 0
    uptime_seconds: float = 0.0
    last_active: float = field(default_factory=time.time)
    memory_usage_mb: float = 0.0

    @property
    def success_rate(self) -> float:
        total = self.tasks_completed + self.tasks_failed
        return self.tasks_completed / total if total > 0 else 0.0

    @property
    def throughput(self) -> float:
        if self.uptime_seconds <= 0:
            return 0.0
        return self.tasks_completed / self.uptime_seconds


@dataclass
class Task:
    """Task to be executed by an agent."""
    id: str = field(default_factory=lambda: str(uuid.uuid4())[:8])
    type: str = ""
    payload: Dict[str, Any] = field(default_factory=dict)
    priority: int = 5
    created_at: float = field(default_factory=time.time)
    timeout: float = 300.0
    retries: int = 3
    assigned_to: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "type": self.type,
            "payload": self.payload,
            "priority": self.priority,
            "created_at": self.created_at,
            "timeout": self.timeout,
            "retries": self.retries,
            "assigned_to": self.assigned_to,
        }


@dataclass
class TaskResult:
    """Result from task execution."""
    task_id: str
    agent_id: str
    success: bool
    output: Any = None
    error: Optional[str] = None
    latency_ms: float = 0.0
    tokens_used: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)


class BaseAgent(ABC):
    """Base class for all agents in the MiMo Swarm system.

    Implements lifecycle hooks: on_start, on_stop, on_pause, on_resume,
    on_message, on_task_assigned, on_error.
    """

    def __init__(
        self,
        agent_id: Optional[str] = None,
        name: str = "agent",
        capabilities: Optional[List[AgentCapability]] = None,
        max_concurrent_tasks: int = 5,
        model: str = "mimo-v2.5-pro",
        config: Optional[Dict[str, Any]] = None,
    ):
        self.agent_id = agent_id or f"{name}-{uuid.uuid4().hex[:6]}"
        self.name = name
        self.state = AgentState.IDLE
        self.capabilities = capabilities or [AgentCapability.EXECUTE]
        self.max_concurrent_tasks = max_concurrent_tasks
        self.model = model
        self.config = config or {}

        self.metrics = AgentMetrics()
        self._tasks: Dict[str, Task] = {}
        self._task_queue: asyncio.Queue = asyncio.Queue()
        self._running_tasks: Dict[str, asyncio.Task] = {}
        self._start_time: float = 0.0
        self._event_handlers: Dict[str, List[Callable]] = {}
        self._message_handlers: Dict[str, Callable] = {}

    @property
    def is_available(self) -> bool:
        return (
            self.state == AgentState.RUNNING
            and len(self._running_tasks) < self.max_concurrent_tasks
        )

    @property
    def load_factor(self) -> float:
        if self.max_concurrent_tasks == 0:
            return 1.0
        return len(self._running_tasks) / self.max_concurrent_tasks

    # --- Lifecycle Hooks (override in subclasses) ---

    async def on_start(self) -> None:
        """Called when the agent starts."""
        pass

    async def on_stop(self) -> None:
        """Called when the agent stops."""
        pass

    async def on_pause(self) -> None:
        """Called when the agent is paused."""
        pass

    async def on_resume(self) -> None:
        """Called when the agent resumes from pause."""
        pass

    async def on_message(self, message: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Called when the agent receives a message. Return response or None."""
        return None

    async def on_task_assigned(self, task: Task) -> bool:
        """Called when a task is assigned. Return True to accept."""
        return True

    async def on_error(self, error: Exception) -> None:
        """Called when an unhandled error occurs."""
        logger.error(f"[{self.agent_id}] Unhandled error: {error}")

    # --- Core Lifecycle ---

    async def start(self) -> None:
        """Start the agent."""
        logger.info(f"[{self.agent_id}] Starting agent '{self.name}'")
        self.state = AgentState.RUNNING
        self._start_time = time.time()
        await self.on_start()
        asyncio.create_task(self._process_loop())

    async def stop(self) -> None:
        """Stop the agent gracefully."""
        logger.info(f"[{self.agent_id}] Stopping agent '{self.name}'")
        self.state = AgentState.TERMINATED
        for task in self._running_tasks.values():
            task.cancel()
        self._running_tasks.clear()
        await self.on_stop()

    async def pause(self) -> None:
        """Pause the agent."""
        if self.state == AgentState.RUNNING:
            self.state = AgentState.PAUSED
            await self.on_pause()

    async def resume(self) -> None:
        """Resume the agent."""
        if self.state == AgentState.PAUSED:
            self.state = AgentState.RUNNING
            await self.on_resume()

    # --- Task Management ---

    async def assign_task(self, task: Task) -> TaskResult:
        """Assign a task to this agent."""
        accepted = await self.on_task_assigned(task)
        if not accepted:
            return TaskResult(
                task_id=task.id,
                agent_id=self.agent_id,
                success=False,
                error="Task rejected by agent",
            )

        self._tasks[task.id] = task
        start_time = time.time()

        try:
            result = await self.execute_task(task)
            latency = (time.time() - start_time) * 1000

            if result.success:
                self.metrics.tasks_completed += 1
            else:
                self.metrics.tasks_failed += 1

            self._update_latency(latency)
            result.latency_ms = latency
            self.metrics.last_active = time.time()
            return result

        except asyncio.TimeoutError:
            self.metrics.tasks_failed += 1
            return TaskResult(
                task_id=task.id,
                agent_id=self.agent_id,
                success=False,
                error=f"Task timed out after {task.timeout}s",
            )
        except Exception as e:
            self.metrics.tasks_failed += 1
            await self.on_error(e)
            return TaskResult(
                task_id=task.id,
                agent_id=self.agent_id,
                success=False,
                error=str(e),
            )
        finally:
            self._tasks.pop(task.id, None)

    @abstractmethod
    async def execute_task(self, task: Task) -> TaskResult:
        """Execute a task. Must be implemented by subclasses."""
        ...

    # --- Internal ---

    def _update_latency(self, latency_ms: float) -> None:
        n = self.metrics.tasks_completed + self.metrics.tasks_failed
        if n <= 1:
            self.metrics.avg_latency_ms = latency_ms
        else:
            self.metrics.avg_latency_ms = (
                self.metrics.avg_latency_ms * (n - 1) + latency_ms
            ) / n

    async def _process_loop(self) -> None:
        """Background loop for processing queued tasks."""
        while self.state == AgentState.RUNNING:
            try:
                await asyncio.sleep(1)
                self.metrics.uptime_seconds = time.time() - self._start_time
            except asyncio.CancelledError:
                break

    def get_status(self) -> Dict[str, Any]:
        return {
            "agent_id": self.agent_id,
            "name": self.name,
            "state": self.state.value,
            "capabilities": [c.value for c in self.capabilities],
            "load_factor": round(self.load_factor, 2),
            "is_available": self.is_available,
            "metrics": {
                "tasks_completed": self.metrics.tasks_completed,
                "tasks_failed": self.metrics.tasks_failed,
                "success_rate": round(self.metrics.success_rate, 3),
                "avg_latency_ms": round(self.metrics.avg_latency_ms, 2),
                "throughput": round(self.metrics.throughput, 4),
                "uptime_seconds": round(self.metrics.uptime_seconds, 1),
                "total_tokens": self.metrics.total_tokens_consumed,
            },
        }
