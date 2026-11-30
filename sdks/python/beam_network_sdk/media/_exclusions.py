"""Nodes a participant leaves out of its next directory joins (docs/media-delivery.md 8.1, 8.6, S56).

An exclusion names a failed placement, not a node id: Core keeps a node's id when it re-places the node
on another Worker, and every re-placement bumps the topology epoch. So exclusions are kept with the
``topology_epoch`` of the join the node failed in, joins send it as ``exclude_epoch`` (the directory
ignores the exclusions once the session's epoch is greater), and a join answering a greater epoch drops
them.
"""

from __future__ import annotations

import time
from collections.abc import Callable

EXCLUSION_SECONDS = 60.0
MAX_EXCLUDED = 32


class NodeExclusions:
    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._nodes: dict[str, float] = {}
        #: Newest epoch seen (failed in, or answered by a join): the excluded nodes failed in it.
        self._epoch = 0

    def add(self, node_id: str, epoch: int) -> None:
        """Excludes ``node_id``, which failed in a join whose ``topology_epoch`` was ``epoch``. A
        failure seen in an older epoch than one already known is not recorded: the node may have
        been re-placed since."""
        if epoch < self._epoch:
            return
        self.observe(epoch)
        self._nodes[node_id] = self._clock() + EXCLUSION_SECONDS

    def observe(self, epoch: int) -> None:
        """A join answered ``epoch``: exclusions of an older epoch name no current placement."""
        if epoch > self._epoch:
            self._nodes.clear()
            self._epoch = epoch

    def request(self) -> tuple[list[str], int | None]:
        """The nodes still excluded (at most 32) and their epoch (None when there are none)."""
        now = self._clock()
        self._nodes = {node: until for node, until in self._nodes.items() if until > now}
        nodes = list(self._nodes)[-MAX_EXCLUDED:]
        return nodes, (self._epoch if nodes else None)
