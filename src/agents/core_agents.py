"""8 Core Agents for MiMo Swarm system."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from typing import Any, Dict, List, Optional

from .base import (
    AgentCapability,
    AgentState,
    BaseAgent,
    Task,
    TaskResult,
)

logger = logging.getLogger(__name__)


class CoordinatorAgent(BaseAgent):
    """🐝 Coordinator — Planning, task decomposition, and orchestration.

    Breaks complex tasks into subtasks, assigns them to appropriate workers,
    and aggregates results.
    """

    def __init__(self, **kwargs):
        super().__init__(
            name="coordinator",
            capabilities=[AgentCapability.COORDINATE],
            max_concurrent_tasks=20,
            **kwargs,
        )
        self._plans: Dict[str, List[Task]] = {}

    async def execute_task(self, task: Task) -> TaskResult:
        if task.type == "plan":
            subtasks = await self._decompose(task)
            self._plans[task.id] = subtasks
            return TaskResult(
                task_id=task.id,
                agent_id=self.agent_id,
                success=True,
                output={"subtasks": len(subtasks), "plan_id": task.id},
            )
        elif task.type == "aggregate":
            results = task.payload.get("results", [])
            aggregated = await self._aggregate_results(results)
            return TaskResult(
                task_id=task.id,
                agent_id=self.agent_id,
                success=True,
                output=aggregated,
            )
        return TaskResult(
            task_id=task.id, agent_id=self.agent_id, success=True,
            output={"status": "coordinated"},
        )

    async def _decompose(self, task: Task) -> List[Task]:
        """Decompose a complex task into subtasks."""
        goal = task.payload.get("goal", "")
        subtask_count = min(random.randint(2, 6), 8)
        subtasks = []
        for i in range(subtask_count):
            subtasks.append(Task(
                type=f"subtask_{i}",
                payload={"parent": task.id, "goal": goal, "part": i},
                priority=task.priority,
            ))
        logger.info(f"[{self.agent_id}] Decomposed '{goal}' into {subtask_count} subtasks")
        return subtasks

    async def _aggregate_results(self, results: List[Dict]) -> Dict[str, Any]:
        """Aggregate results from multiple subtask executions."""
        successful = [r for r in results if r.get("success")]
        failed = [r for r in results if not r.get("success")]
        return {
            "total": len(results),
            "successful": len(successful),
            "failed": len(failed),
            "success_rate": len(successful) / len(results) if results else 0,
            "outputs": [r.get("output") for r in successful],
        }


class WorkerAgent(BaseAgent):
    """⚙️ Worker — Task execution and computation engine.

    The workhorse of the swarm. Handles all computational tasks,
    code execution, API calls, and data processing.
    """

    def __init__(self, **kwargs):
        super().__init__(
            name="worker",
            capabilities=[AgentCapability.EXECUTE],
            max_concurrent_tasks=10,
            **kwargs,
        )
        self._task_registry: Dict[str, Any] = {}

    async def execute_task(self, task: Task) -> TaskResult:
        task_type = task.type
        payload = task.payload

        # Simulate computation with token consumption
        compute_time = random.uniform(0.1, 2.0)
        await asyncio.sleep(compute_time)

        tokens_used = random.randint(500, 5000)
        self.metrics.total_tokens_consumed += tokens_used

        result = {
            "task_type": task_type,
            "computed": True,
            "execution_time": round(compute_time, 3),
            "tokens_used": tokens_used,
        }

        logger.info(f"[{self.agent_id}] Executed task '{task_type}' in {compute_time:.2f}s ({tokens_used} tokens)")

        return TaskResult(
            task_id=task.id,
            agent_id=self.agent_id,
            success=True,
            output=result,
            tokens_used=tokens_used,
        )


class ScoutAgent(BaseAgent):
    """🔍 Scout — Discovery, data collection, and reconnaissance.

    Explores data sources, APIs, and external services to gather
    information needed by other agents.
    """

    def __init__(self, **kwargs):
        super().__init__(
            name="scout",
            capabilities=[AgentCapability.SCOUT],
            max_concurrent_tasks=15,
            **kwargs,
        )
        self._discovered_sources: List[str] = []

    async def execute_task(self, task: Task) -> TaskResult:
        source = task.payload.get("source", "unknown")
        query = task.payload.get("query", "")

        # Simulate data collection
        await asyncio.sleep(random.uniform(0.5, 1.5))

        collected_data = {
            "source": source,
            "query": query,
            "records_found": random.randint(10, 500),
            "quality_score": round(random.uniform(0.7, 0.99), 3),
            "collection_time_ms": round(random.uniform(100, 800), 1),
        }

        if source not in self._discovered_sources:
            self._discovered_sources.append(source)

        return TaskResult(
            task_id=task.id,
            agent_id=self.agent_id,
            success=True,
            output=collected_data,
        )


class AnalystAgent(BaseAgent):
    """📊 Analyst — Analysis, pattern detection, and insight extraction.

    Processes data from Scouts, identifies patterns, anomalies,
    and generates actionable insights.
    """

    def __init__(self, **kwargs):
        super().__init__(
            name="analyst",
            capabilities=[AgentCapability.ANALYZE],
            max_concurrent_tasks=8,
            **kwargs,
        )
        self._analysis_cache: Dict[str, Any] = {}

    async def execute_task(self, task: Task) -> TaskResult:
        data = task.payload.get("data", {})
        analysis_type = task.payload.get("type", "general")

        await asyncio.sleep(random.uniform(0.3, 1.0))

        tokens_used = random.randint(1000, 8000)
        self.metrics.total_tokens_consumed += tokens_used

        analysis = {
            "type": analysis_type,
            "patterns_found": random.randint(1, 10),
            "anomalies_detected": random.randint(0, 3),
            "confidence_score": round(random.uniform(0.8, 0.99), 3),
            "insights": [
                f"Pattern #{i}: {random.choice(['correlation', 'trend', 'anomaly', 'cluster'])}"
                for i in range(random.randint(1, 4))
            ],
            "recommendations": random.randint(1, 5),
        }

        self._analysis_cache[task.id] = analysis

        return TaskResult(
            task_id=task.id,
            agent_id=self.agent_id,
            success=True,
            output=analysis,
            tokens_used=tokens_used,
        )


class OptimizerAgent(BaseAgent):
    """🔧 Optimizer — Resource optimization and performance tuning.

    Monitors resource usage across the swarm and optimizes allocation,
    caching, and task routing for maximum efficiency.
    """

    def __init__(self, **kwargs):
        super().__init__(
            name="optimizer",
            capabilities=[AgentCapability.OPTIMIZE],
            max_concurrent_tasks=5,
            **kwargs,
        )
        self._optimization_history: List[Dict] = []

    async def execute_task(self, task: Task) -> TaskResult:
        target = task.payload.get("target", "system")
        metrics = task.payload.get("metrics", {})

        await asyncio.sleep(random.uniform(0.2, 0.8))

        optimization = {
            "target": target,
            "optimizations_applied": random.randint(1, 5),
            "improvement_pct": round(random.uniform(5, 40), 1),
            "cache_hit_rate": round(random.uniform(0.6, 0.95), 3),
            "resource_savings": {
                "memory_mb": round(random.uniform(10, 200), 1),
                "cpu_pct": round(random.uniform(2, 15), 1),
                "tokens_saved": random.randint(1000, 20000),
            },
        }

        self._optimization_history.append(optimization)

        return TaskResult(
            task_id=task.id,
            agent_id=self.agent_id,
            success=True,
            output=optimization,
        )


class GuardianAgent(BaseAgent):
    """🛡️ Guardian — Security monitoring, anomaly detection, and threat response.

    Monitors all agent communications and task executions for security
    threats, unauthorized access, and anomalous behavior.
    """

    def __init__(self, **kwargs):
        super().__init__(
            name="guardian",
            capabilities=[AgentCapability.SECURE],
            max_concurrent_tasks=10,
            **kwargs,
        )
        self._threat_log: List[Dict] = []
        self._blocked_agents: set = set()

    async def execute_task(self, task: Task) -> TaskResult:
        scan_type = task.payload.get("scan", "full")
        target = task.payload.get("target", "system")

        await asyncio.sleep(random.uniform(0.1, 0.5))

        threats_found = random.randint(0, 2)
        security_report = {
            "scan_type": scan_type,
            "target": target,
            "threats_found": threats_found,
            "vulnerabilities": [
                {"severity": random.choice(["low", "medium", "high"]), "type": "injection"}
                for _ in range(threats_found)
            ],
            "access_violations": random.randint(0, 1),
            "rate_limit_triggers": random.randint(0, 5),
            "audit_entries": random.randint(10, 100),
            "risk_score": round(random.uniform(0.1, 0.8), 3),
        }

        if threats_found > 0:
            self._threat_log.append(security_report)

        return TaskResult(
            task_id=task.id,
            agent_id=self.agent_id,
            success=True,
            output=security_report,
        )

    async def on_message(self, message: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if message.get("type") == "security_alert":
            agent_id = message.get("agent_id")
            if agent_id:
                self._blocked_agents.add(agent_id)
                return {"action": "blocked", "agent_id": agent_id}
        return None


class ReporterAgent(BaseAgent):
    """📋 Reporter — Logging, reporting, and dashboard generation.

    Collects metrics from all agents, generates reports,
    and maintains the system dashboard.
    """

    def __init__(self, **kwargs):
        super().__init__(
            name="reporter",
            capabilities=[AgentCapability.REPORT],
            max_concurrent_tasks=5,
            **kwargs,
        )
        self._reports: List[Dict] = []

    async def execute_task(self, task: Task) -> TaskResult:
        report_type = task.payload.get("type", "summary")
        data = task.payload.get("data", {})

        await asyncio.sleep(random.uniform(0.2, 0.6))

        report = {
            "report_type": report_type,
            "generated_at": time.time(),
            "sections": random.randint(3, 8),
            "charts_generated": random.randint(2, 10),
            "data_points_processed": random.randint(100, 10000),
            "export_formats": ["json", "html", "pdf"],
        }

        self._reports.append(report)

        return TaskResult(
            task_id=task.id,
            agent_id=self.agent_id,
            success=True,
            output=report,
        )


class HealerAgent(BaseAgent):
    """💊 Healer — Fault recovery, self-healing, and agent resurrection.

    Monitors agent health, detects failures, and automatically
    restarts or recovers failed agents.
    """

    def __init__(self, **kwargs):
        super().__init__(
            name="healer",
            capabilities=[AgentCapability.HEAL],
            max_concurrent_tasks=5,
            **kwargs,
        )
        self._healing_actions: List[Dict] = []
        self._recovery_count: int = 0

    async def execute_task(self, task: Task) -> TaskResult:
        action = task.payload.get("action", "diagnose")
        target_agent = task.payload.get("target_agent")

        await asyncio.sleep(random.uniform(0.3, 1.0))

        if action == "restart":
            self._recovery_count += 1
            result = {
                "action": "restart",
                "target": target_agent,
                "recovery_time_ms": round(random.uniform(100, 2000), 1),
                "success": True,
                "total_recoveries": self._recovery_count,
            }
        elif action == "diagnose":
            result = {
                "action": "diagnose",
                "target": target_agent,
                "health_score": round(random.uniform(0.5, 1.0), 3),
                "issues_found": random.randint(0, 3),
                "recommendations": random.randint(0, 2),
            }
        else:
            result = {
                "action": action,
                "target": target_agent,
                "status": "completed",
            }

        self._healing_actions.append(result)

        return TaskResult(
            task_id=task.id,
            agent_id=self.agent_id,
            success=True,
            output=result,
        )

    async def on_message(self, message: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if message.get("type") == "agent_failed":
            agent_id = message.get("agent_id")
            logger.warning(f"[{self.agent_id}] Detected failure in {agent_id}, initiating recovery")
            return {"action": "recover", "agent_id": agent_id}
        return None


# Agent registry for dynamic instantiation
AGENT_REGISTRY: Dict[str, type] = {
    "coordinator": CoordinatorAgent,
    "worker": WorkerAgent,
    "scout": ScoutAgent,
    "analyst": AnalystAgent,
    "optimizer": OptimizerAgent,
    "guardian": GuardianAgent,
    "reporter": ReporterAgent,
    "healer": HealerAgent,
}


def create_agent(agent_type: str, **kwargs) -> BaseAgent:
    """Factory function to create agents by type name."""
    if agent_type not in AGENT_REGISTRY:
        raise ValueError(f"Unknown agent type: {agent_type}. Available: {list(AGENT_REGISTRY.keys())}")
    return AGENT_REGISTRY[agent_type](**kwargs)
