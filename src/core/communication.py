"""Inter-agent communication bus — pub/sub, direct messaging, request-reply."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Coroutine, Dict, List, Optional

logger = logging.getLogger(__name__)


class MessageType(Enum):
    DIRECT = "direct"
    BROADCAST = "broadcast"
    PUBLISH = "publish"
    REQUEST = "request"
    RESPONSE = "response"
    SYSTEM = "system"


@dataclass
class Message:
    """Message envelope for inter-agent communication."""
    id: str = field(default_factory=lambda: str(uuid.uuid4())[:8])
    type: MessageType = MessageType.DIRECT
    sender: str = ""
    receiver: str = ""
    topic: str = ""
    payload: Dict[str, Any] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)
    reply_to: Optional[str] = None
    ttl: float = 30.0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "type": self.type.value,
            "sender": self.sender,
            "receiver": self.receiver,
            "topic": self.topic,
            "payload": self.payload,
            "timestamp": self.timestamp,
            "reply_to": self.reply_to,
        }


class CommunicationBus:
    """Asynchronous message bus for agent communication.

    Supports:
    - Direct messaging between agents
    - Pub/Sub with topic-based routing
    - Request/Reply with timeout
    - Broadcast to all agents
    - Message history and replay
    """

    def __init__(self, max_history: int = 10000):
        self._subscriptions: Dict[str, List[str]] = defaultdict(list)
        self._handlers: Dict[str, Callable] = {}
        self._message_history: List[Message] = []
        self._max_history = max_history
        self._pending_replies: Dict[str, asyncio.Future] = {}
        self._dead_letter_queue: List[Message] = []
        self._stats = {
            "total_sent": 0,
            "total_delivered": 0,
            "total_failed": 0,
            "total_broadcasts": 0,
        }

    # --- Registration ---

    def register(self, agent_id: str, handler: Callable) -> None:
        """Register an agent's message handler."""
        self._handlers[agent_id] = handler
        logger.debug(f"[CommBus] Registered handler for {agent_id}")

    def unregister(self, agent_id: str) -> None:
        """Unregister an agent."""
        self._handlers.pop(agent_id, None)
        for topic_subs in self._subscriptions.values():
            if agent_id in topic_subs:
                topic_subs.remove(agent_id)

    # --- Pub/Sub ---

    def subscribe(self, agent_id: str, topic: str) -> None:
        """Subscribe an agent to a topic."""
        if agent_id not in self._subscriptions[topic]:
            self._subscriptions[topic].append(agent_id)
            logger.debug(f"[CommBus] {agent_id} subscribed to '{topic}'")

    def unsubscribe(self, agent_id: str, topic: str) -> None:
        """Unsubscribe an agent from a topic."""
        if agent_id in self._subscriptions[topic]:
            self._subscriptions[topic].remove(agent_id)

    async def publish(self, topic: str, sender: str, payload: Dict[str, Any]) -> int:
        """Publish a message to a topic. Returns number of subscribers notified."""
        message = Message(
            type=MessageType.PUBLISH,
            sender=sender,
            topic=topic,
            payload=payload,
        )
        subscribers = self._subscriptions.get(topic, [])
        delivered = 0

        for agent_id in subscribers:
            if agent_id != sender and agent_id in self._handlers:
                try:
                    await self._deliver(agent_id, message)
                    delivered += 1
                except Exception as e:
                    logger.error(f"[CommBus] Failed to deliver to {agent_id}: {e}")

        self._stats["total_sent"] += 1
        self._stats["total_delivered"] += delivered
        self._record(message)
        return delivered

    # --- Direct Messaging ---

    async def send(self, sender: str, receiver: str, payload: Dict[str, Any]) -> bool:
        """Send a direct message to an agent."""
        message = Message(
            type=MessageType.DIRECT,
            sender=sender,
            receiver=receiver,
            payload=payload,
        )

        if receiver not in self._handlers:
            logger.warning(f"[CommBus] Receiver {receiver} not registered")
            self._dead_letter_queue.append(message)
            self._stats["total_failed"] += 1
            return False

        try:
            await self._deliver(receiver, message)
            self._stats["total_sent"] += 1
            self._stats["total_delivered"] += 1
            self._record(message)
            return True
        except Exception as e:
            logger.error(f"[CommBus] Send failed: {e}")
            self._stats["total_failed"] += 1
            return False

    # --- Request/Reply ---

    async def request(
        self,
        sender: str,
        receiver: str,
        payload: Dict[str, Any],
        timeout: float = 10.0,
    ) -> Optional[Dict[str, Any]]:
        """Send a request and wait for a reply."""
        message = Message(
            type=MessageType.REQUEST,
            sender=sender,
            receiver=receiver,
            payload=payload,
        )

        future: asyncio.Future = asyncio.get_event_loop().create_future()
        self._pending_replies[message.id] = future

        success = await self.send(sender, receiver, payload)
        if not success:
            self._pending_replies.pop(message.id, None)
            return None

        try:
            return await asyncio.wait_for(future, timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning(f"[CommBus] Request {message.id} timed out")
            self._pending_replies.pop(message.id, None)
            return None

    async def reply(self, agent_id: str, request_id: str, payload: Dict[str, Any]) -> None:
        """Reply to a request."""
        future = self._pending_replies.pop(request_id, None)
        if future and not future.done():
            future.set_result(payload)

        message = Message(
            type=MessageType.RESPONSE,
            sender=agent_id,
            payload=payload,
            reply_to=request_id,
        )
        self._record(message)

    # --- Broadcast ---

    async def broadcast(self, sender: str, payload: Dict[str, Any]) -> int:
        """Broadcast a message to all registered agents."""
        message = Message(
            type=MessageType.BROADCAST,
            sender=sender,
            payload=payload,
        )
        delivered = 0

        for agent_id, handler in self._handlers.items():
            if agent_id != sender:
                try:
                    await self._deliver(agent_id, message)
                    delivered += 1
                except Exception as e:
                    logger.error(f"[CommBus] Broadcast delivery failed for {agent_id}: {e}")

        self._stats["total_sent"] += 1
        self._stats["total_broadcasts"] += 1
        self._stats["total_delivered"] += delivered
        self._record(message)
        return delivered

    # --- Internal ---

    async def _deliver(self, agent_id: str, message: Message) -> None:
        """Deliver a message to an agent's handler."""
        handler = self._handlers.get(agent_id)
        if handler:
            if asyncio.iscoroutinefunction(handler):
                await handler(message.to_dict())
            else:
                handler(message.to_dict())

    def _record(self, message: Message) -> None:
        """Record message in history."""
        self._message_history.append(message)
        if len(self._message_history) > self._max_history:
            self._message_history = self._message_history[-self._max_history:]

    # --- Query ---

    def get_subscribers(self, topic: str) -> List[str]:
        return self._subscriptions.get(topic, [])

    def get_topics(self) -> List[str]:
        return list(self._subscriptions.keys())

    def get_stats(self) -> Dict[str, Any]:
        return {
            **self._stats,
            "registered_handlers": len(self._handlers),
            "active_topics": len(self._subscriptions),
            "pending_replies": len(self._pending_replies),
            "dead_letters": len(self._dead_letter_queue),
            "history_size": len(self._message_history),
        }

    def get_recent_messages(self, limit: int = 50) -> List[Dict[str, Any]]:
        return [m.to_dict() for m in self._message_history[-limit:]]
