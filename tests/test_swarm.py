"""Unit tests for MiMo Swarm core components."""

import asyncio
import pytest
import time
from unittest.mock import AsyncMock, MagicMock

import sys
sys.path.insert(0, ".")

from src.agents.base import AgentCapability, AgentState, BaseAgent, Task, TaskResult
from src.agents.core_agents import (
    CoordinatorAgent, WorkerAgent, ScoutAgent, AnalystAgent,
    OptimizerAgent, GuardianAgent, ReporterAgent, HealerAgent,
    AGENT_REGISTRY, create_agent,
)
from src.core.kernel import KernelConfig, SwarmKernel
from src.core.communication import CommunicationBus, Message, MessageType
from src.core.consensus import ConsensusEngine, ConsensusType
from src.core.load_balancer import BalancingStrategy, LoadBalancer
from src.core.monitor import AlertSeverity, Monitor
from src.core.security import AuditAction, Permission, SecurityManager


# --- Agent Tests ---

class TestBaseAgent:
    def test_agent_state_enum(self):
        assert AgentState.IDLE.value == "idle"
        assert AgentState.RUNNING.value == "running"
        assert AgentState.TERMINATED.value == "terminated"

    def test_agent_capability_enum(self):
        assert AgentCapability.EXECUTE.value == "execute"
        assert AgentCapability.ANALYZE.value == "analyze"

    def test_task_creation(self):
        task = Task(type="test", payload={"key": "value"}, priority=3)
        assert task.type == "test"
        assert task.payload == {"key": "value"}
        assert task.priority == 3
        assert len(task.id) == 8

    def test_task_to_dict(self):
        task = Task(type="test")
        d = task.to_dict()
        assert d["type"] == "test"
        assert "id" in d
        assert "created_at" in d

    def test_task_result(self):
        result = TaskResult(task_id="abc", agent_id="worker-1", success=True, output={"ok": True})
        assert result.success
        assert result.output == {"ok": True}

    def test_agent_metrics(self):
        from src.agents.base import AgentMetrics
        m = AgentMetrics(tasks_completed=90, tasks_failed=10)
        assert m.success_rate == 0.9
        assert m.throughput == 0.0  # uptime is 0


class TestCoreAgents:
    def test_create_agent(self):
        for agent_type in AGENT_REGISTRY:
            agent = create_agent(agent_type)
            assert agent.name == agent_type
            assert agent.state == AgentState.IDLE

    def test_create_unknown_agent(self):
        with pytest.raises(ValueError):
            create_agent("unknown")

    def test_agent_availability(self):
        agent = create_agent("worker")
        assert not agent.is_available  # IDLE state
        agent.state = AgentState.RUNNING
        assert agent.is_available

    def test_agent_load_factor(self):
        agent = create_agent("worker")
        assert agent.load_factor == 0.0
        agent._running_tasks = {"t1": MagicMock(), "t2": MagicMock()}
        assert agent.load_factor == 0.2


# --- Kernel Tests ---

class TestSwarmKernel:
    @pytest.mark.asyncio
    async def test_kernel_spawn_agents(self):
        kernel = SwarmKernel(KernelConfig(max_agents=20))
        await kernel.start()
        assert kernel.agent_count == 8  # All core agents
        assert len(kernel.running_agents) == 8
        await kernel.stop()

    @pytest.mark.asyncio
    async def test_kernel_dispatch_task(self):
        kernel = SwarmKernel(KernelConfig(max_agents=20))
        await kernel.start()
        task = Task(type="execute", payload={"test": True})
        result = await kernel.dispatch_task(task)
        assert result.success
        await kernel.stop()

    @pytest.mark.asyncio
    async def test_kernel_broadcast_task(self):
        kernel = SwarmKernel(KernelConfig(max_agents=20))
        await kernel.start()
        task = Task(type="broadcast_test", payload={"data": 123})
        results = await kernel.broadcast_task(task)
        assert len(results) > 0
        await kernel.stop()

    @pytest.mark.asyncio
    async def test_kernel_status(self):
        kernel = SwarmKernel(KernelConfig(max_agents=20))
        await kernel.start()
        status = kernel.get_status()
        assert status["total_agents"] == 8
        assert "agents" in status
        await kernel.stop()


# --- Communication Tests ---

class TestCommunicationBus:
    @pytest.mark.asyncio
    async def test_direct_message(self):
        bus = CommunicationBus()
        received = []

        async def handler(msg):
            received.append(msg)

        bus.register("agent-1", handler)
        bus.register("agent-2", handler)

        success = await bus.send("agent-1", "agent-2", {"hello": "world"})
        assert success
        assert len(received) == 1
        assert received[0]["payload"]["hello"] == "world"

    @pytest.mark.asyncio
    async def test_pub_sub(self):
        bus = CommunicationBus()
        received = []

        async def handler(msg):
            received.append(msg)

        bus.register("sub-1", handler)
        bus.subscribe("sub-1", "test-topic")

        delivered = await bus.publish("test-topic", "publisher", {"data": 42})
        assert delivered == 1
        assert len(received) == 1

    @pytest.mark.asyncio
    async def test_broadcast(self):
        bus = CommunicationBus()
        count = 0

        async def handler(msg):
            nonlocal count
            count += 1

        for i in range(5):
            bus.register(f"agent-{i}", handler)

        delivered = await bus.broadcast("agent-0", {"broadcast": True})
        assert delivered == 4  # All except sender
        assert count == 4

    @pytest.mark.asyncio
    async def test_dead_letter(self):
        bus = CommunicationBus()
        success = await bus.send("sender", "nonexistent", {"data": 1})
        assert not success
        assert len(bus._dead_letter_queue) == 1

    def test_stats(self):
        bus = CommunicationBus()
        stats = bus.get_stats()
        assert stats["total_sent"] == 0
        assert stats["registered_handlers"] == 0


# --- Consensus Tests ---

class TestConsensusEngine:
    def test_majority_consensus(self):
        engine = ConsensusEngine()
        proposal = engine.create_proposal("p1", "agent-1", {"action": "deploy"})

        # 3 out of 5 agents vote "yes"
        for i in range(3):
            engine.cast_vote(f"agent-{i}", "p1", "yes")
        for i in range(3, 5):
            engine.cast_vote(f"agent-{i}", "p1", "no")

        result = engine.check_consensus("p1", total_agents=5)
        assert result == "yes"

    def test_supermajority_no_consensus(self):
        engine = ConsensusEngine()
        engine.create_proposal("p2", "agent-1", {"action": "scale"},
                               consensus_type=ConsensusType.SUPERMAJORITY)

        # 3 out of 5 = 60% < 66% threshold
        for i in range(3):
            engine.cast_vote(f"agent-{i}", "p2", "yes")
        for i in range(3, 5):
            engine.cast_vote(f"agent-{i}", "p2", "no")

        result = engine.check_consensus("p2", total_agents=5)
        assert result is None  # Not enough for supermajority

    def test_unanimous_consensus(self):
        engine = ConsensusEngine()
        engine.create_proposal("p3", "agent-1", {"action": "restart"},
                               consensus_type=ConsensusType.UNANIMOUS)

        for i in range(5):
            engine.cast_vote(f"agent-{i}", "p3", "approve")

        result = engine.check_consensus("p3", total_agents=5)
        assert result == "approve"

    def test_weighted_consensus(self):
        engine = ConsensusEngine()
        engine.set_agent_weight("expert", 5.0)
        engine.create_proposal("p4", "agent-1", {"action": "optimize"},
                               consensus_type=ConsensusType.WEIGHTED)

        engine.cast_vote("expert", "p4", "yes")
        engine.cast_vote("novice-1", "p4", "no")
        engine.cast_vote("novice-2", "p4", "no")

        result = engine.check_consensus("p4", total_agents=3)
        assert result == "yes"  # Expert's 5.0 weight > 2.0 combined

    def test_leader_election(self):
        engine = ConsensusEngine()
        leader = engine.elect_leader(["agent-1", "agent-2", "agent-3"])
        assert leader in ["agent-1", "agent-2", "agent-3"]
        assert engine.get_leader() == leader
        assert engine.get_term() == 1

    def test_duplicate_vote(self):
        engine = ConsensusEngine()
        engine.create_proposal("p5", "agent-1", {"action": "test"})
        assert engine.cast_vote("agent-1", "p5", "yes")
        assert not engine.cast_vote("agent-1", "p5", "no")  # Duplicate


# --- Load Balancer Tests ---

class TestLoadBalancer:
    def test_round_robin(self):
        lb = LoadBalancer(BalancingStrategy.ROUND_ROBIN)
        for i in range(3):
            lb.register_agent(f"agent-{i}", max_tasks=10)

        selected = set()
        for _ in range(6):
            agent_id = lb.select_agent()
            selected.add(agent_id)

        assert len(selected) == 3  # All agents selected

    def test_least_loaded(self):
        lb = LoadBalancer(BalancingStrategy.LEAST_LOADED)
        lb.register_agent("agent-1", max_tasks=10)
        lb.register_agent("agent-2", max_tasks=10)

        lb.update_load("agent-1", 8)
        lb.update_load("agent-2", 2)

        selected = lb.select_agent()
        assert selected == "agent-2"  # Least loaded

    def test_capability_match(self):
        lb = LoadBalancer(BalancingStrategy.CAPABILITY_MATCH)
        lb.register_agent("worker-1", capabilities=["execute", "compute"])
        lb.register_agent("analyst-1", capabilities=["analyze", "patterns"])

        selected = lb.select_agent(required_capabilities=["analyze"])
        assert selected == "analyst-1"

    def test_no_available_agents(self):
        lb = LoadBalancer(BalancingStrategy.LEAST_LOADED)
        lb.register_agent("agent-1", max_tasks=1)
        lb.update_load("agent-1", 1)  # Fully loaded

        selected = lb.select_agent()
        assert selected is None

    def test_report_result(self):
        lb = LoadBalancer(BalancingStrategy.ADAPTIVE)
        lb.register_agent("agent-1")
        lb.report_result("agent-1", "task-1", success=True, latency_ms=150)

        loads = lb.get_agent_loads()
        assert loads["agent-1"]["total_completed"] == 1


# --- Monitor Tests ---

class TestMonitor:
    def test_record_metric(self):
        m = Monitor()
        m.record("cpu", 50.0)
        m.record("cpu", 75.0)
        assert m.get_latest("cpu") == 75.0

    def test_increment(self):
        m = Monitor()
        m.increment("requests")
        m.increment("requests", 5)
        assert m.get_latest("requests") == 6.0

    def test_threshold_alert(self):
        m = Monitor()
        m.set_threshold("cpu", warning=70, error=85, critical=95)
        m.record("cpu", 90.0)
        alerts = m.get_active_alerts()
        assert len(alerts) == 1
        assert alerts[0]["severity"] == "error"

    def test_health_score(self):
        m = Monitor()
        m.update_health_score("kernel", 0.9)
        m.update_health_score("network", 0.3)
        health = m.get_system_health()
        assert health["overall"] == 0.6
        assert "network" in health["unhealthy_components"]

    def test_dashboard(self):
        m = Monitor()
        m.record("test", 1.0)
        dash = m.get_dashboard()
        assert dash["total_metrics"] == 1
        assert dash["total_data_points"] == 1

    def test_percentile(self):
        m = Monitor()
        for i in range(100):
            m.record("latency", float(i))
        p95 = m.get_percentile("latency", 95)
        assert p95 == 95.0


# --- Security Tests ---

class TestSecurityManager:
    def test_grant_revoke_permission(self):
        sec = SecurityManager()
        sec.grant_permission("agent-1", Permission.READ)
        assert sec.has_permission("agent-1", Permission.READ)
        sec.revoke_permission("agent-1", Permission.READ)
        assert not sec.has_permission("agent-1", Permission.READ)

    def test_admin_permission(self):
        sec = SecurityManager()
        sec.grant_permission("admin-agent", Permission.ADMIN)
        assert sec.has_permission("admin-agent", Permission.KILL)  # Admin implies all

    def test_rate_limiting(self):
        sec = SecurityManager()
        sec.set_rate_limit("agent-1", max_requests=3, window_seconds=60)

        assert sec.check_access("agent-1", AuditAction.TASK_DISPATCH)
        assert sec.check_access("agent-1", AuditAction.TASK_DISPATCH)
        assert sec.check_access("agent-1", AuditAction.TASK_DISPATCH)
        assert not sec.check_access("agent-1", AuditAction.TASK_DISPATCH)  # 4th = blocked

    def test_blocked_agent(self):
        sec = SecurityManager()
        sec._blocked_agents.add("bad-agent")
        assert not sec.has_permission("bad-agent", Permission.READ)

    def test_audit_log(self):
        sec = SecurityManager()
        sec.log_action(AuditAction.AGENT_SPAWN, "agent-1", {"type": "worker"})
        sec.log_action(AuditAction.TASK_COMPLETE, "agent-1", {"task_id": "t1"})

        log = sec.get_audit_log(agent_id="agent-1")
        assert len(log) == 2

    def test_api_key(self):
        sec = SecurityManager()
        key = sec.create_api_key("agent-1", "test-key")
        assert len(key) == 32

        entry = sec.validate_api_key(key)
        assert entry["agent_id"] == "agent-1"

        sec.revoke_api_key(key)
        assert sec.validate_api_key(key) is None

    def test_stats(self):
        sec = SecurityManager()
        stats = sec.get_stats()
        assert stats["total_permissions_granted"] == 0
        assert stats["blocked_agents"] == 0
