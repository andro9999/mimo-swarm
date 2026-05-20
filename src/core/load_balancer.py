"""Adaptive load balancer for intelligent task distribution."""

from __future__ import annotations

import logging
import random
import time
from collections import defaultdict
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


class BalancingStrategy(Enum):
    """Task distribution strategies."""
    ROUND_ROBIN = "round_robin"
    LEAST_LOADED = "least_loaded"
    CAPABILITY_MATCH = "capability_match"
    WEIGHTED = "weighted"
    AFFINITY = "affinity"
    ADAPTIVE = "adaptive"


@dataclass
class AgentLoad:
    """Load tracking for an agent."""
    agent_id: str
    active_tasks: int = 0
    max_tasks: int = 10
    total_completed: int = 0
    total_failed: int = 0
    avg_latency_ms: float = 0.0
    last_assigned: float = 0.0
    capabilities: List[str] = field(default_factory=list)

    @property
    def load_factor(self) -> float:
        return self.active_tasks / self.max_tasks if self.max_tasks > 0 else 1.0

    @property
    def success_rate(self) -> float:
        total = self.total_completed + self.total_failed
        return self.total_completed / total if total > 0 else 1.0


class LoadBalancer:
    """Adaptive load balancer for distributing tasks across agents.

    6 strategies:
    - Round Robin: rotate through agents sequentially
    - Least Loaded: assign to agent with lowest load
    - Capability Match: match task requirements to agent capabilities
    - Weighted: probability proportional to weight
    - Affinity: prefer agents that previously handled similar tasks
    - Adaptive: automatically switch strategy based on performance
    """

    def __init__(self, default_strategy: BalancingStrategy = BalancingStrategy.ADAPTIVE):
        self._strategy = default_strategy
        self._agents: Dict[str, AgentLoad] = {}
        self._round_robin_index: int = 0
        self._affinity_map: Dict[str, str] = {}  # task_type -> preferred_agent
        self._strategy_performance: Dict[str, Dict[str, float]] = defaultdict(
            lambda: {"successes": 0, "failures": 0, "avg_latency": 0}
        )
        self._rebalance_interval: float = 60.0
        self._last_rebalance: float = time.time()

    # --- Agent Registration ---

    def register_agent(
        self,
        agent_id: str,
        max_tasks: int = 10,
        capabilities: Optional[List[str]] = None,
    ) -> None:
        self._agents[agent_id] = AgentLoad(
            agent_id=agent_id,
            max_tasks=max_tasks,
            capabilities=capabilities or [],
        )
        logger.debug(f"[LoadBalancer] Registered {agent_id} (max: {max_tasks})")

    def unregister_agent(self, agent_id: str) -> None:
        self._agents.pop(agent_id, None)

    def update_load(self, agent_id: str, active_tasks: int) -> None:
        if agent_id in self._agents:
            self._agents[agent_id].active_tasks = active_tasks

    # --- Task Assignment ---

    def select_agent(
        self,
        task_type: str = "",
        required_capabilities: Optional[List[str]] = None,
        exclude: Optional[List[str]] = None,
    ) -> Optional[str]:
        """Select the best agent for a task using the current strategy."""
        available = [
            a for a in self._agents.values()
            if a.load_factor < 1.0 and (not exclude or a.agent_id not in exclude)
        ]

        if not available:
            logger.warning("[LoadBalancer] No available agents")
            return None

        # Filter by capabilities if required
        if required_capabilities:
            capable = [
                a for a in available
                if any(cap in a.capabilities for cap in required_capabilities)
            ]
            if capable:
                available = capable

        # Apply strategy
        if self._strategy == BalancingStrategy.ROUND_ROBIN:
            return self._round_robin(available)
        elif self._strategy == BalancingStrategy.LEAST_LOADED:
            return self._least_loaded(available)
        elif self._strategy == BalancingStrategy.CAPABILITY_MATCH:
            return self._capability_match(available, required_capabilities or [])
        elif self._strategy == BalancingStrategy.WEIGHTED:
            return self._weighted(available)
        elif self._strategy == BalancingStrategy.AFFINITY:
            return self._affinity(available, task_type)
        elif self._strategy == BalancingStrategy.ADAPTIVE:
            return self._adaptive(available, task_type, required_capabilities)
        else:
            return self._least_loaded(available)

    # --- Strategy Implementations ---

    def _round_robin(self, agents: List[AgentLoad]) -> str:
        """Round-robin: rotate through agents."""
        if not agents:
            return ""
        self._round_robin_index = (self._round_robin_index + 1) % len(agents)
        return agents[self._round_robin_index].agent_id

    def _least_loaded(self, agents: List[AgentLoad]) -> str:
        """Select agent with lowest load factor."""
        return min(agents, key=lambda a: a.load_factor).agent_id

    def _capability_match(self, agents: List[AgentLoad], required: List[str]) -> str:
        """Select agent with best capability match."""
        def match_score(agent: AgentLoad) -> float:
            if not required:
                return 1.0 - agent.load_factor
            matches = sum(1 for cap in required if cap in agent.capabilities)
            return matches / len(required) * (1.0 - agent.load_factor)

        return max(agents, key=match_score).agent_id

    def _weighted(self, agents: List[AgentLoad]) -> str:
        """Weighted random selection based on success rate and inverse load."""
        weights = []
        for a in agents:
            w = a.success_rate * (1.0 - a.load_factor)
            weights.append(max(w, 0.01))

        total = sum(weights)
        r = random.uniform(0, total)
        cumulative = 0
        for agent, weight in zip(agents, weights):
            cumulative += weight
            if r <= cumulative:
                return agent.agent_id
        return agents[-1].agent_id

    def _affinity(self, agents: List[AgentLoad], task_type: str) -> str:
        """Prefer agent that previously handled similar tasks."""
        preferred = self._affinity_map.get(task_type)
        if preferred and any(a.agent_id == preferred and a.load_factor < 1.0 for a in agents):
            return preferred

        selected = self._least_loaded(agents)
        if task_type:
            self._affinity_map[task_type] = selected
        return selected

    def _adaptive(
        self,
        agents: List[AgentLoad],
        task_type: str,
        capabilities: Optional[List[str]],
    ) -> str:
        """Adaptively choose strategy based on performance."""
        # Check if we should rebalance strategy
        if time.time() - self._last_rebalance > self._rebalance_interval:
            self._rebalance_strategy()
            self._last_rebalance = time.time()

        # Default: use least loaded with capability consideration
        if capabilities:
            return self._capability_match(agents, capabilities)
        return self._least_loaded(agents)

    def _rebalance_strategy(self) -> None:
        """Analyze performance and switch strategy if needed."""
        best_strategy = BalancingStrategy.LEAST_LOADED
        best_score = 0

        for strategy_name, perf in self._strategy_performance.items():
            total = perf["successes"] + perf["failures"]
            if total > 0:
                score = perf["successes"] / total
                if score > best_score:
                    best_score = score
                    try:
                        best_strategy = BalancingStrategy(strategy_name)
                    except ValueError:
                        pass

        if best_strategy != self._strategy:
            logger.info(f"[LoadBalancer] Adaptive switch: {self._strategy.value} -> {best_strategy.value}")
            self._strategy = best_strategy

    # --- Result Reporting ---

    def report_result(self, agent_id: str, task_type: str, success: bool, latency_ms: float) -> None:
        """Report task result for adaptive optimization."""
        agent = self._agents.get(agent_id)
        if agent:
            if success:
                agent.total_completed += 1
            else:
                agent.total_failed += 1

            # Update average latency
            total = agent.total_completed + agent.total_failed
            agent.avg_latency_ms = (agent.avg_latency_ms * (total - 1) + latency_ms) / total

        # Track strategy performance
        perf = self._strategy_performance[self._strategy.value]
        if success:
            perf["successes"] += 1
        else:
            perf["failures"] += 1

        # Update affinity on success
        if success and task_type:
            self._affinity_map[task_type] = agent_id

    # --- Configuration ---

    def set_strategy(self, strategy: BalancingStrategy) -> None:
        logger.info(f"[LoadBalancer] Strategy set to {strategy.value}")
        self._strategy = strategy

    # --- Query ---

    def get_strategy(self) -> str:
        return self._strategy.value

    def get_agent_loads(self) -> Dict[str, Dict[str, Any]]:
        return {
            aid: {
                "active_tasks": a.active_tasks,
                "max_tasks": a.max_tasks,
                "load_factor": round(a.load_factor, 3),
                "success_rate": round(a.success_rate, 3),
                "avg_latency_ms": round(a.avg_latency_ms, 2),
                "total_completed": a.total_completed,
                "total_failed": a.total_failed,
            }
            for aid, a in self._agents.items()
        }

    def get_stats(self) -> Dict[str, Any]:
        loads = list(self._agents.values())
        return {
            "strategy": self._strategy.value,
            "total_agents": len(self._agents),
            "available_agents": sum(1 for a in loads if a.load_factor < 1.0),
            "avg_load_factor": round(
                sum(a.load_factor for a in loads) / len(loads) if loads else 0, 3
            ),
            "total_completed": sum(a.total_completed for a in loads),
            "total_failed": sum(a.total_failed for a in loads),
            "affinity_mappings": len(self._affinity_map),
        }
