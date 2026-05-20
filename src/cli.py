"""CLI interface for MiMo Swarm."""

from __future__ import annotations

import asyncio
import json
import sys

try:
    import click
except ImportError:
    print("Install click: pip install click")
    sys.exit(1)

from .main import SwarmOS


@click.group()
@click.version_option(version="1.0.0", prog_name="MiMo Swarm")
def cli():
    """🐝 MiMo Swarm — Multi-Agent Orchestration Framework

    Spawn, Coordinate, Self-Heal & Scale Thousands of Autonomous Agents.
    """
    pass


@cli.command()
@click.option("--host", default="0.0.0.0", help="API host")
@click.option("--port", type=int, default=8000, help="API port")
@click.option("--max-agents", type=int, default=1000, help="Maximum agents")
@click.option("--strategy", default="adaptive", help="Load balancing strategy")
def start(host, port, max_agents, strategy):
    """Start the SwarmOS."""
    click.echo("🐝 Starting MiMo Swarm...")

    config = {
        "max_agents": max_agents,
        "load_balancer_strategy": strategy,
    }

    swarm = SwarmOS(config=config)

    async def run():
        await swarm.boot()
        swarm.run_server(host=host, port=port)

    asyncio.run(run())


@cli.command()
@click.argument("agent_type")
@click.option("--count", type=int, default=1, help="Number of agents to spawn")
def spawn(agent_type, count):
    """Spawn a new agent."""
    click.echo(f"Spawning {count}x {agent_type} agent(s)...")
    # Would connect to running SwarmOS via API
    click.echo("Connect to running instance via API: POST /agents/spawn")


@cli.command()
def status():
    """Show system status."""
    click.echo("🐝 MiMo Swarm Status")
    click.echo("Connect to running instance: GET /status")


@cli.command()
@click.argument("task_type")
@click.option("--payload", default="{}", help="Task payload (JSON)")
def task(task_type, payload):
    """Submit a task."""
    try:
        data = json.loads(payload)
    except json.JSONDecodeError:
        click.echo("Error: payload must be valid JSON")
        return

    click.echo(f"Submitting task: {task_type}")
    click.echo(f"Payload: {json.dumps(data, indent=2)}")
    click.echo("Connect to running instance: POST /tasks/submit")


@cli.command()
def agents():
    """List all agents."""
    click.echo("🐝 Agent List")
    click.echo("Connect to running instance: GET /agents")


@cli.command()
def metrics():
    """Show system metrics."""
    click.echo("📊 System Metrics")
    click.echo("Connect to running instance: GET /metrics")


@cli.command()
def health():
    """Health check."""
    click.echo("💚 Health Check")
    click.echo("Connect to running instance: GET /health")


def main():
    cli()


if __name__ == "__main__":
    main()
