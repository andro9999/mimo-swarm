"""SwarmKernel — Central orchestrator for the MiMo Swarm system.

Manages agent lifecycle, task dispatch, self-healing, and priority scheduling.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set

from ..agents.base import AgentState, BaseAgent, Task, TaskResult
from ..agents.core_agents import AGENT_REGISTRY, create_agent

logger = logging.getLogger(__name__)


@dataclass
class KernelConfig:
    """Kernel configuration."""
    max_agents: int = 1000
    heartbeat_interval: float = 5.0
    health_check_interval: float = 10.0
    task_timeout: float = 300.0
    max_retries: int = 3
    self_heal_enabled: bool = True
    auto_scale: bool = True
    min_agents: int = 8
    scale_up_threshold: float = 0.8
    scale_down_threshold: float = 0.2


class SwarmKernel:
    """Central orchestrator that manages the entire agent swarm.

    Responsibilities:
    - Agent lifecycle (spawn, kill, restart)
    - Task dispatch and scheduling
    - Health monitoring and self-healing
    - Auto-scaling based on load
    """

    def __init__(self, config: Optional[KernelConfig] = None):
        self.config = config or KernelConfig()
        self.kernel_id = f"kernel-{uuid.uuid4().hex[:6]}"
        self._agents: Dict[str, BaseAgent] = {}
        self._task_queue: asyncio.PriorityQueue = asyncio.PriorityQueue()
        self._results: Dict[str, TaskResult] = {}
        self._running = False
        self._event_handlers: Dict[str, List[Callable]] = {}
        self._start_time: float = 0.0
        self._total_tasks_dispatched: int = 0
        self._total_tasks_completed: int = 0
        self._total_tasks_failed: int = 0

    @property
    def agent_count(self) -> int:
        return len(self._agents)

    @property
    def running_agents(self) -> List[str]:
        return [
            aid for aid, agent in self._agents.items()
            if agent.state == AgentState.RUNNING
        ]

    @property
    def available_agents(self) -> List[BaseAgent]:
        return [a for a in self._agents.values() if a.is_available]

    # --- Lifecycle ---

    async def start(self) -> None:
        """Start the kernel and spawn core agents."""
        logger.info(f"[{self.kernel_id}] Starting SwarmKernel")
        self._running = True
        self._start_time = time.time()

        # Spawn all 8 core agents
        for agent_type in AGENT_REGISTRY:
            await self.spawn_agent(agent_type)

        # Start background tasks
        asyncio.create_task(self._heartbeat_loop())
        asyncio.create_task(self._health_check_loop())
        asyncio.create_task(self._dispatch_loop())

        logger.info(f"[{self.kernel_id}] Kernel started with {self.agent_count} agents")

    async def stop(self) -> None:
        """Stop all agents and the kernel."""
        logger.info(f"[{self.kernel_id}] Stopping SwarmKernel")
        self._running = False
        for agent in list(self._agents.values()):
            await agent.stop()
        self._agents.clear()

    # --- Agent Management ---

    async def spawn_agent(
        self,
        agent_type: str,
        agent_id: Optional[str] = None,
        **kwargs,
    ) -> str:
        """Spawn a new agent and add it to the swarm."""
        if self.agent_count >= self.config.max_agents:
            raise RuntimeError(f"Max agents ({self.config.max_agents}) reached")

        agent = create_agent(agent_type, agent_id=agent_id, **kwargs)
        self._agents[agent.agent_id] = agent
        await agent.start()

        self._emit("agent_spawned", {"agent_id": agent.agent_id, "type": agent_type})
        logger.info(f"[{self.kernel_id}] Spawned agent: {agent.agent_id} ({agent_type})")
        return agent.agent_id

    async def kill_agent(self, agent_id: str) -> bool:
        """Kill an agent by ID."""
        agent = self._agents.get(agent_id)
        if not agent:
            return False

        await agent.stop()
        del self._agents[agent_id]
        self._emit("agent_killed", {"agent_id": agent_id})
        logger.info(f"[{self.kernel_id}] Killed agent: {agent_id}")
        return True

    async def restart_agent(self, agent_id: str) -> bool:
        """Restart an agent — stop then start."""
        agent = self._agents.get(agent_id)
        if not agent:
            return False

        agent_type = agent.name
        await self.kill_agent(agent_id)
        await self.spawn_agent(agent_type)
        self._emit("agent_restarted", {"agent_id": agent_id})
        logger.info(f"[{self.kernel_id}] Restarted agent: {agent_id}")
        return True

    def get_agent(self, agent_id: str) -> Optional[BaseAgent]:
        return self._agents.get(agent_id)

    # --- Task Dispatch ---

    async def dispatch_task(self, task: Task) -> TaskResult:
        """Dispatch a task to the best available agent."""
        self._total_tasks_dispatched += 1
        task.assigned_to = self._select_agent(task)

        if not task.assigned_to:
            # Queue if no agent available
            await self._task_queue.put((task.priority, task))
            return TaskResult(
                task_id=task.id,
                agent_id="kernel",
                success=False,
                error="No available agent, task queued",
            )

        agent = self._agents[task.assigned_to]
        result = await agent.assign_task(task)
        self._results[task.id] = result

        if result.success:
            self._total_tasks_completed += 1
        else:
            self._total_tasks_failed += 1

        return result

    async def broadcast_task(self, task: Task) -> List[TaskResult]:
        """Broadcast a task to all available agents."""
        results = []
        for agent in self.available_agents:
            t = Task(
                type=task.type,
                payload=task.payload.copy(),
                priority=task.priority,
            )
            t.assigned_to = agent.agent_id
            result = await agent.assign_task(t)
            results.append(result)
        return results

    def _select_agent(self, task: Task) -> Optional[str]:
        """Select the best agent for a task based on load and capability."""
        candidates = [
            a for a in self._agents.values()
            if a.is_available and a.state == AgentState.RUNNING
        ]

        if not candidates:
            return None

        # Prefer agents with matching task type in name
        type_match = [a for a in candidates if task.type.startswith(a.name)]
        if type_match:
            candidates = type_match

        # Select least loaded
        candidates.sort(key=lambda a: a.load_factor)
        return candidates[0].agent_id

    # --- Background Loops ---

    async def _heartbeat_loop(self) -> None:
        """Periodic heartbeat check."""
        while self._running:
            await asyncio.sleep(self.config.heartbeat_interval)
            for agent in self._agents.values():
                if agent.state == AgentState.ERROR:
                    logger.warning(f"[{self.kernel_id}] Agent {agent.agent_id} in ERROR state")
                    if self.config.self_heal_enabled:
                        await self.restart_agent(agent.agent_id)

    async def _health_check_loop(self) -> None:
        """Periodic health check and auto-scaling."""
        while self._running:
            await asyncio.sleep(self.config.health_check_interval)
            if self.config.auto_scale:
                await self._auto_scale()

    async def _dispatch_loop(self) -> None:
        """Process queued tasks when agents become available."""
        while self._running:
            try:
                priority, task = await asyncio.wait_for(
                    self._task_queue.get(), timeout=1.0
                )
                result = await self.dispatch_task(task)
                if not result.success:
                    # Re-queue if still no agent
                    await self._task_queue.put((priority, task))
            except asyncio.TimeoutError:
                continue

    async def _auto_scale(self) -> None:
        """Auto-scale agents based on load."""
        if not self._agents:
            return

        avg_load = sum(a.load_factor for a in self._agents.values()) / len(self._agents)

        if avg_load > self.config.scale_up_threshold and self.agent_count < self.config.max_agents:
            # Scale up: add a worker
            await self.spawn_agent("worker")
            logger.info(f"[{self.kernel_id}] Auto-scaled UP: +1 worker (avg load: {avg_load:.2f})")

        elif avg_load < self.config.scale_down_threshold and self.agent_count > self.config.min_agents:
            # Scale down: remove a worker
            workers = [a for a in self._agents.values() if a.name == "worker" and a.load_factor == 0]
            if workers:
                await self.kill_agent(workers[0].agent_id)
                logger.info(f"[{self.kernel_id}] Auto-scaled DOWN: -1 worker (avg load: {avg_load:.2f})")

    # --- Events ---

    def on(self, event: str, handler: Callable) -> None:
        self._event_handlers.setdefault(event, []).append(handler)

    def _emit(self, event: str, data: Dict[str, Any]) -> None:
        for handler in self._event_handlers.get(event, []):
            try:
                handler(data)
            except Exception as e:
                logger.error(f"[{self.kernel_id}] Event handler error: {e}")

    # --- Status ---

    def get_status(self) -> Dict[str, Any]:
        uptime = time.time() - self._start_time if self._start_time else 0
        return {
            "kernel_id": self.kernel_id,
            "uptime_seconds": round(uptime, 1),
            "total_agents": self.agent_count,
            "running_agents": len(self.running_agents),
            "available_agents": len(self.available_agents),
            "total_tasks_dispatched": self._total_tasks_dispatched,
            "total_tasks_completed": self._total_tasks_completed,
            "total_tasks_failed": self._total_tasks_failed,
            "queued_tasks": self._task_queue.qsize(),
            "agents": {
                aid: agent.get_status()
                for aid, agent in self._agents.items()
            },
        }
