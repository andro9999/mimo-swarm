"""SwarmOS entry point — initialize and run the complete system."""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
from typing import Optional

from .core.kernel import KernelConfig, SwarmKernel
from .core.communication import CommunicationBus
from .core.consensus import ConsensusEngine
from .core.load_balancer import BalancingStrategy, LoadBalancer
from .core.monitor import Monitor
from .core.security import Permission, SecurityManager
from .core.gateway import SwarmGateway

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("swarm")


class SwarmOS:
    """Main operating system for MiMo Swarm.

    Initializes and connects all core subsystems:
    - Kernel (orchestrator)
    - Communication Bus (messaging)
    - Consensus Engine (decision-making)
    - Load Balancer (task distribution)
    - Monitor (metrics & alerts)
    - Security (access control & audit)
    - Gateway (REST + WebSocket API)
    """

    def __init__(self, config: Optional[dict] = None):
        self.config = config or {}
        self.kernel: Optional[SwarmKernel] = None
        self.comm_bus: Optional[CommunicationBus] = None
        self.consensus: Optional[ConsensusEngine] = None
        self.load_balancer: Optional[LoadBalancer] = None
        self.monitor: Optional[Monitor] = None
        self.security: Optional[SecurityManager] = None
        self.gateway: Optional[SwarmGateway] = None
        self._running = False

    async def boot(self) -> None:
        """Boot the SwarmOS — initialize all subsystems."""
        logger.info("=" * 60)
        logger.info("🐝 MiMo Swarm — Multi-Agent Orchestration Framework")
        logger.info("=" * 60)

        # Initialize subsystems
        logger.info("[Boot] Initializing Monitor...")
        self.monitor = Monitor()

        logger.info("[Boot] Initializing Security Manager...")
        self.security = SecurityManager()
        self._setup_default_permissions()

        logger.info("[Boot] Initializing Communication Bus...")
        self.comm_bus = CommunicationBus()

        logger.info("[Boot] Initializing Consensus Engine...")
        self.consensus = ConsensusEngine()

        logger.info("[Boot] Initializing Load Balancer...")
        self.load_balancer = LoadBalancer(
            default_strategy=BalancingStrategy(
                self.config.get("load_balancer_strategy", "adaptive")
            )
        )

        logger.info("[Boot] Initializing SwarmKernel...")
        kernel_config = KernelConfig(
            max_agents=self.config.get("max_agents", 1000),
            self_heal_enabled=self.config.get("self_heal", True),
            auto_scale=self.config.get("auto_scale", True),
        )
        self.kernel = SwarmKernel(config=kernel_config)

        # Connect kernel events to monitor
        self.kernel.on("agent_spawned", lambda d: self.monitor.record("agents_spawned", 1))
        self.kernel.on("agent_killed", lambda d: self.monitor.record("agents_killed", 1))

        # Start kernel (spawns all 8 core agents)
        await self.kernel.start()

        # Register agents with load balancer
        for agent_id, agent in self.kernel._agents.items():
            self.load_balancer.register_agent(
                agent_id,
                max_tasks=agent.max_concurrent_tasks,
                capabilities=[c.value for c in agent.capabilities],
            )

        logger.info("[Boot] Initializing API Gateway...")
        self.gateway = SwarmGateway(
            kernel=self.kernel,
            comm_bus=self.comm_bus,
            consensus=self.consensus,
            monitor=self.monitor,
            security=self.security,
        )

        self._running = True
        logger.info("=" * 60)
        logger.info("🐝 SwarmOS booted successfully!")
        logger.info(f"   Agents: {self.kernel.agent_count}")
        logger.info(f"   Strategy: {self.load_balancer.get_strategy()}")
        logger.info(f"   Self-heal: {kernel_config.self_heal_enabled}")
        logger.info(f"   Auto-scale: {kernel_config.auto_scale}")
        logger.info("=" * 60)

    async def shutdown(self) -> None:
        """Graceful shutdown."""
        logger.info("[Shutdown] Shutting down SwarmOS...")
        self._running = False

        if self.kernel:
            await self.kernel.stop()

        logger.info("[Shutdown] SwarmOS stopped.")

    def run_server(self, host: str = "0.0.0.0", port: int = 8000) -> None:
        """Run the API gateway server."""
        if self.gateway:
            self.gateway.run(host=host, port=port)

    def _setup_default_permissions(self) -> None:
        """Set up default permissions for core agents."""
        core_agents = [
            "coordinator", "worker", "scout", "analyst",
            "optimizer", "guardian", "reporter", "healer",
        ]

        for agent in core_agents:
            self.security.grant_permission(f"{agent}-*", Permission.READ)
            self.security.grant_permission(f"{agent}-*", Permission.WRITE)
            self.security.grant_permission(f"{agent}-*", Permission.EXECUTE)

        # Coordinator gets admin
        self.security.grant_permission("coordinator-*", Permission.ADMIN)
        self.security.grant_permission("coordinator-*", Permission.SPAWN)
        self.security.grant_permission("coordinator-*", Permission.KILL)

        # Guardian gets admin for security
        self.security.grant_permission("guardian-*", Permission.ADMIN)


async def main():
    """Main entry point."""
    import argparse

    parser = argparse.ArgumentParser(description="MiMo Swarm — Multi-Agent Orchestration Framework")
    parser.add_argument("--host", default="0.0.0.0", help="API host")
    parser.add_argument("--port", type=int, default=8000, help="API port")
    parser.add_argument("--max-agents", type=int, default=1000, help="Maximum agents")
    parser.add_argument("--no-self-heal", action="store_true", help="Disable self-healing")
    parser.add_argument("--no-auto-scale", action="store_true", help="Disable auto-scaling")
    parser.add_argument("--strategy", default="adaptive", help="Load balancing strategy")

    args = parser.parse_args()

    config = {
        "max_agents": args.max_agents,
        "self_heal": not args.no_self_heal,
        "auto_scale": not args.no_auto_scale,
        "load_balancer_strategy": args.strategy,
    }

    swarm = SwarmOS(config=config)

    # Handle signals
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(swarm.shutdown()))

    await swarm.boot()
    swarm.run_server(host=args.host, port=args.port)


if __name__ == "__main__":
    asyncio.run(main())
