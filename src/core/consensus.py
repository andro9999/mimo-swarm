"""Distributed consensus protocols for multi-agent decision making."""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections import Counter
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set

logger = logging.getLogger(__name__)


class ConsensusType(Enum):
    """Supported consensus protocols."""
    MAJORITY = "majority"
    SUPERMAJORITY = "supermajority"
    UNANIMOUS = "unanimous"
    WEIGHTED = "weighted"
    RAFT = "raft"


@dataclass
class Vote:
    """A vote cast by an agent."""
    agent_id: str
    proposal_id: str
    value: Any
    weight: float = 1.0
    timestamp: float = field(default_factory=time.time)


@dataclass
class Proposal:
    """A proposal to be decided by consensus."""
    id: str
    proposer: str
    content: Dict[str, Any]
    consensus_type: ConsensusType = ConsensusType.MAJORITY
    timeout: float = 30.0
    created_at: float = field(default_factory=time.time)
    votes: List[Vote] = field(default_factory=list)
    decided: bool = False
    result: Optional[Any] = None

    @property
    def vote_count(self) -> int:
        return len(self.votes)

    @property
    def unique_voters(self) -> Set[str]:
        return {v.agent_id for v in self.votes}


class ConsensusEngine:
    """Distributed consensus engine for agent decision-making.

    Supports 5 protocols:
    - Majority: >50% agreement
    - Supermajority: >66% agreement
    - Unanimous: 100% agreement
    - Weighted: vote weight based on agent reputation
    - Raft: leader election with log replication
    """

    def __init__(self):
        self._proposals: Dict[str, Proposal] = {}
        self._agent_weights: Dict[str, float] = {}
        self._leader: Optional[str] = None
        self._term: int = 0
        self._committed_log: List[Dict[str, Any]] = []
        self._stats = {
            "proposals_created": 0,
            "consensus_reached": 0,
            "consensus_failed": 0,
            "total_votes": 0,
        }

    # --- Proposal Management ---

    def create_proposal(
        self,
        proposal_id: str,
        proposer: str,
        content: Dict[str, Any],
        consensus_type: ConsensusType = ConsensusType.MAJORITY,
        timeout: float = 30.0,
    ) -> Proposal:
        """Create a new proposal for consensus."""
        proposal = Proposal(
            id=proposal_id,
            proposer=proposer,
            content=content,
            consensus_type=consensus_type,
            timeout=timeout,
        )
        self._proposals[proposal_id] = proposal
        self._stats["proposals_created"] += 1
        logger.info(f"[Consensus] Proposal '{proposal_id}' created by {proposer} ({consensus_type.value})")
        return proposal

    def cast_vote(self, agent_id: str, proposal_id: str, value: Any) -> bool:
        """Cast a vote on a proposal."""
        proposal = self._proposals.get(proposal_id)
        if not proposal or proposal.decided:
            return False

        if agent_id in proposal.unique_voters:
            logger.warning(f"[Consensus] {agent_id} already voted on {proposal_id}")
            return False

        weight = self._agent_weights.get(agent_id, 1.0)
        vote = Vote(agent_id=agent_id, proposal_id=proposal_id, value=value, weight=weight)
        proposal.votes.append(vote)
        self._stats["total_votes"] += 1

        logger.debug(f"[Consensus] {agent_id} voted '{value}' on {proposal_id} (weight: {weight})")
        return True

    # --- Consensus Check ---

    def check_consensus(self, proposal_id: str, total_agents: int) -> Optional[Any]:
        """Check if consensus has been reached on a proposal."""
        proposal = self._proposals.get(proposal_id)
        if not proposal or proposal.decided:
            return proposal.result if proposal else None

        result = None

        if proposal.consensus_type == ConsensusType.MAJORITY:
            result = self._check_majority(proposal, total_agents)
        elif proposal.consensus_type == ConsensusType.SUPERMAJORITY:
            result = self._check_supermajority(proposal, total_agents)
        elif proposal.consensus_type == ConsensusType.UNANIMOUS:
            result = self._check_unanimous(proposal, total_agents)
        elif proposal.consensus_type == ConsensusType.WEIGHTED:
            result = self._check_weighted(proposal)
        elif proposal.consensus_type == ConsensusType.RAFT:
            result = self._check_raft(proposal, total_agents)

        if result is not None:
            proposal.decided = True
            proposal.result = result
            self._stats["consensus_reached"] += 1
            self._committed_log.append({
                "proposal_id": proposal_id,
                "result": result,
                "votes": len(proposal.votes),
                "timestamp": time.time(),
            })
            logger.info(f"[Consensus] Consensus reached on {proposal_id}: {result}")

        return result

    # --- Protocol Implementations ---

    def _check_majority(self, proposal: Proposal, total_agents: int) -> Optional[Any]:
        """Majority: >50% of agents must agree."""
        threshold = total_agents / 2
        vote_counts = Counter(v.value for v in proposal.votes)
        for value, count in vote_counts.items():
            if count > threshold:
                return value
        return None

    def _check_supermajority(self, proposal: Proposal, total_agents: int) -> Optional[Any]:
        """Supermajority: >66% of agents must agree."""
        threshold = total_agents * 2 / 3
        vote_counts = Counter(v.value for v in proposal.votes)
        for value, count in vote_counts.items():
            if count > threshold:
                return value
        return None

    def _check_unanimous(self, proposal: Proposal, total_agents: int) -> Optional[Any]:
        """Unanimous: all agents must agree."""
        if len(proposal.votes) < total_agents:
            return None
        vote_counts = Counter(v.value for v in proposal.votes)
        if len(vote_counts) == 1:
            return list(vote_counts.keys())[0]
        return None

    def _check_weighted(self, proposal: Proposal) -> Optional[Any]:
        """Weighted: votes weighted by agent reputation."""
        if not proposal.votes:
            return None

        weighted_votes: Dict[Any, float] = {}
        for vote in proposal.votes:
            weighted_votes[vote.value] = weighted_votes.get(vote.value, 0) + vote.weight

        total_weight = sum(weighted_votes.values())
        for value, weight in weighted_votes.items():
            if weight / total_weight > 0.5:
                return value
        return None

    def _check_raft(self, proposal: Proposal, total_agents: int) -> Optional[Any]:
        """Raft-style: majority with leader election."""
        if self._leader and self._leader in proposal.unique_voters:
            leader_vote = next(
                (v for v in proposal.votes if v.agent_id == self._leader), None
            )
            if leader_vote:
                majority_result = self._check_majority(proposal, total_agents)
                if majority_result == leader_vote.value:
                    return majority_result

        # Fallback to majority
        return self._check_majority(proposal, total_agents)

    # --- Leader Election (Raft) ---

    def elect_leader(self, candidates: List[str]) -> str:
        """Elect a leader using randomized timeout (Raft-style)."""
        if not candidates:
            raise ValueError("No candidates for leader election")

        self._term += 1
        self._leader = random.choice(candidates)  # Simplified election
        logger.info(f"[Consensus] Leader elected: {self._leader} (term {self._term})")
        return self._leader

    # --- Weight Management ---

    def set_agent_weight(self, agent_id: str, weight: float) -> None:
        self._agent_weights[agent_id] = max(0.0, min(weight, 10.0))

    def adjust_weight(self, agent_id: str, delta: float) -> float:
        current = self._agent_weights.get(agent_id, 1.0)
        new_weight = max(0.0, min(current + delta, 10.0))
        self._agent_weights[agent_id] = new_weight
        return new_weight

    # --- Query ---

    def get_proposal(self, proposal_id: str) -> Optional[Proposal]:
        return self._proposals.get(proposal_id)

    def get_leader(self) -> Optional[str]:
        return self._leader

    def get_term(self) -> int:
        return self._term

    def get_committed_log(self) -> List[Dict[str, Any]]:
        return self._committed_log.copy()

    def get_stats(self) -> Dict[str, Any]:
        return {
            **self._stats,
            "active_proposals": sum(1 for p in self._proposals.values() if not p.decided),
            "decided_proposals": sum(1 for p in self._proposals.values() if p.decided),
            "current_leader": self._leader,
            "current_term": self._term,
            "committed_entries": len(self._committed_log),
        }
