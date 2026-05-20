"""REST + WebSocket API Gateway for MiMo Swarm."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger(__name__)

try:
    from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
    from fastapi.middleware.cors import CORSMiddleware
    from pydantic import BaseModel
    HAS_FASTAPI = True
except ImportError:
    HAS_FASTAPI = False

# --- Pydantic Models ---

if HAS_FASTAPI:
    class TaskRequest(BaseModel):
        type: str
        payload: Dict[str, Any] = {}
        priority: int = 5
        timeout: float = 300.0

    class AgentSpawnRequest(BaseModel):
        agent_type: str
        config: Dict[str, Any] = {}

    class MessageRequest(BaseModel):
        receiver: str
        payload: Dict[str, Any]

    class BroadcastRequest(BaseModel):
        payload: Dict[str, Any]

    class ProposalRequest(BaseModel):
        content: Dict[str, Any]
        consensus_type: str = "majority"
        timeout: float = 30.0


class SwarmGateway:
    """REST + WebSocket API Gateway.

    Endpoints:
    - GET  /status          — System status
    - GET  /agents          — List all agents
    - GET  /agents/{id}     — Agent details
    - POST /agents/spawn    — Spawn new agent
    - POST /agents/{id}/kill — Kill agent
    - POST /tasks/submit    — Submit task
    - POST /tasks/broadcast — Broadcast task to all agents
    - GET  /metrics         — System metrics
    - GET  /health          — Health check
    - POST /messages/send   — Send message between agents
    - POST /messages/broadcast — Broadcast message
    - GET  /audit           — Audit log
    - WS   /ws              — Real-time updates
    """

    def __init__(self, kernel=None, comm_bus=None, consensus=None, monitor=None, security=None):
        self.kernel = kernel
        self.comm_bus = comm_bus
        self.consensus = consensus
        self.monitor = monitor
        self.security = security

        self._ws_clients: List[WebSocket] = []
        self._app: Optional[FastAPI] = None

        if HAS_FASTAPI:
            self._build_app()

    def _build_app(self) -> None:
        self._app = FastAPI(
            title="MiMo Swarm API",
            description="Multi-Agent Orchestration Framework — REST + WebSocket API",
            version="1.0.0",
        )

        self._app.add_middleware(
            CORSMiddleware,
            allow_origins=["*"],
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
        )

        self._register_routes()

    def _register_routes(self) -> None:
        app = self._app

        @app.get("/")
        async def root():
            return {"name": "MiMo Swarm", "version": "1.0.0", "status": "running"}

        @app.get("/status")
        async def get_status():
            status = {}
            if self.kernel:
                status["kernel"] = self.kernel.get_status()
            if self.comm_bus:
                status["communication"] = self.comm_bus.get_stats()
            if self.consensus:
                status["consensus"] = self.consensus.get_stats()
            if self.monitor:
                status["monitor"] = self.monitor.get_dashboard()
            if self.security:
                status["security"] = self.security.get_stats()
            return status

        @app.get("/agents")
        async def list_agents():
            if not self.kernel:
                raise HTTPException(503, "Kernel not initialized")
            return {
                "total": self.kernel.agent_count,
                "agents": {
                    aid: agent.get_status()
                    for aid, agent in self.kernel._agents.items()
                },
            }

        @app.get("/agents/{agent_id}")
        async def get_agent(agent_id: str):
            if not self.kernel:
                raise HTTPException(503, "Kernel not initialized")
            agent = self.kernel.get_agent(agent_id)
            if not agent:
                raise HTTPException(404, f"Agent {agent_id} not found")
            return agent.get_status()

        @app.post("/agents/spawn")
        async def spawn_agent(request: AgentSpawnRequest):
            if not self.kernel:
                raise HTTPException(503, "Kernel not initialized")
            try:
                agent_id = await self.kernel.spawn_agent(
                    request.agent_type, **request.config
                )
                await self._broadcast_ws({"event": "agent_spawned", "agent_id": agent_id})
                return {"agent_id": agent_id, "type": request.agent_type}
            except Exception as e:
                raise HTTPException(400, str(e))

        @app.post("/agents/{agent_id}/kill")
        async def kill_agent(agent_id: str):
            if not self.kernel:
                raise HTTPException(503, "Kernel not initialized")
            success = await self.kernel.kill_agent(agent_id)
            if not success:
                raise HTTPException(404, f"Agent {agent_id} not found")
            await self._broadcast_ws({"event": "agent_killed", "agent_id": agent_id})
            return {"killed": agent_id}

        @app.post("/agents/{agent_id}/restart")
        async def restart_agent(agent_id: str):
            if not self.kernel:
                raise HTTPException(503, "Kernel not initialized")
            success = await self.kernel.restart_agent(agent_id)
            if not success:
                raise HTTPException(404, f"Agent {agent_id} not found")
            return {"restarted": agent_id}

        @app.post("/tasks/submit")
        async def submit_task(request: TaskRequest):
            if not self.kernel:
                raise HTTPException(503, "Kernel not initialized")
            from ..agents.base import Task
            task = Task(
                type=request.type,
                payload=request.payload,
                priority=request.priority,
                timeout=request.timeout,
            )
            result = await self.kernel.dispatch_task(task)
            await self._broadcast_ws({
                "event": "task_completed",
                "task_id": task.id,
                "success": result.success,
            })
            return {
                "task_id": task.id,
                "success": result.success,
                "output": result.output,
                "error": result.error,
                "latency_ms": result.latency_ms,
            }

        @app.post("/tasks/broadcast")
        async def broadcast_task(request: TaskRequest):
            if not self.kernel:
                raise HTTPException(503, "Kernel not initialized")
            from ..agents.base import Task
            task = Task(
                type=request.type,
                payload=request.payload,
                priority=request.priority,
            )
            results = await self.kernel.broadcast_task(task)
            return {
                "task_id": task.id,
                "results": [
                    {
                        "agent_id": r.agent_id,
                        "success": r.success,
                        "output": r.output,
                    }
                    for r in results
                ],
            }

        @app.get("/metrics")
        async def get_metrics():
            if not self.monitor:
                raise HTTPException(503, "Monitor not initialized")
            return self.monitor.get_dashboard()

        @app.get("/metrics/{name}")
        async def get_metric(name: str, last_n: int = 100):
            if not self.monitor:
                raise HTTPException(503, "Monitor not initialized")
            return {
                "name": name,
                "latest": self.monitor.get_latest(name),
                "series": self.monitor.get_series(name, last_n),
            }

        @app.get("/health")
        async def health_check():
            if not self.monitor:
                return {"status": "ok"}
            return self.monitor.get_system_health()

        @app.get("/audit")
        async def get_audit_log(agent_id: Optional[str] = None, limit: int = 100):
            if not self.security:
                raise HTTPException(503, "Security not initialized")
            return self.security.get_audit_log(agent_id=agent_id, limit=limit)

        @app.websocket("/ws")
        async def websocket_endpoint(websocket: WebSocket):
            await websocket.accept()
            self._ws_clients.append(websocket)
            logger.info(f"[Gateway] WebSocket client connected ({len(self._ws_clients)} total)")

            try:
                while True:
                    data = await websocket.receive_text()
                    # Echo back or handle commands
                    try:
                        msg = json.loads(data)
                        if msg.get("type") == "subscribe":
                            # Future: topic-based subscriptions
                            await websocket.send_json({"status": "subscribed"})
                    except json.JSONDecodeError:
                        pass
            except WebSocketDisconnect:
                self._ws_clients.remove(websocket)
                logger.info(f"[Gateway] WebSocket client disconnected ({len(self._ws_clients)} total)")

    async def _broadcast_ws(self, data: Dict[str, Any]) -> None:
        """Broadcast a message to all WebSocket clients."""
        disconnected = []
        for ws in self._ws_clients:
            try:
                await ws.send_json(data)
            except Exception:
                disconnected.append(ws)

        for ws in disconnected:
            self._ws_clients.remove(ws)

    @property
    def app(self) -> Optional[FastAPI]:
        return self._app

    def run(self, host: str = "0.0.0.0", port: int = 8000) -> None:
        """Run the gateway server."""
        if not HAS_FASTAPI:
            logger.error("[Gateway] FastAPI not installed. Install with: pip install fastapi uvicorn")
            return

        import uvicorn
        logger.info(f"[Gateway] Starting server on {host}:{port}")
        uvicorn.run(self._app, host=host, port=port, log_level="info")
