/**
 * Nodes a client leaves out of its next directory joins (docs/media-delivery.md 8.1, 8.6, S56).
 *
 * An exclusion names a failed **placement**, not a node id: Core keeps a node's id when it re-places
 * the node on another Worker, and every re-placement bumps the topology epoch. So each exclusion is
 * kept with the `topology_epoch` of the join the client was using when the node failed, the joins send
 * that epoch as `exclude_epoch` (the directory ignores the exclusions once the session's epoch is
 * greater), and a join response with a greater epoch drops them here too. A client whose only SFU
 * failed then reconnects to the recovered SFU instead of waiting on `topology_pending`.
 */

export interface ExclusionRequest {
  excludeNodeIds: string[];
  excludeEpoch?: number;
}

export class NodeExclusions {
  readonly #nodes = new Set<string>();
  /** The newest epoch seen (failed in, or answered by a join): the excluded nodes failed in it. */
  #epoch: number | undefined;

  /**
   * Excludes `nodeId`, which failed in a join whose `topology_epoch` was `epoch`. A failure seen in an
   * older epoch than one already known is not recorded: the node may have been re-placed since.
   */
  add(nodeId: string, epoch: number): void {
    if (this.#epoch !== undefined && epoch < this.#epoch) return;
    this.observe(epoch);
    this.#nodes.add(nodeId);
  }

  /** A join answered with `epoch`: exclusions from an older epoch no longer name a current placement. */
  observe(epoch: number): void {
    if (this.#epoch === undefined || epoch > this.#epoch) {
      this.#nodes.clear();
      this.#epoch = epoch;
    }
  }

  has(nodeId: string): boolean {
    return this.#nodes.has(nodeId);
  }

  get size(): number {
    return this.#nodes.size;
  }

  /** Second chance: every ranked node failed, try them all again. */
  clear(): void {
    this.#nodes.clear();
  }

  /** What the next join sends. */
  request(): ExclusionRequest {
    if (this.#nodes.size === 0 || this.#epoch === undefined) return { excludeNodeIds: [] };
    return { excludeNodeIds: [...this.#nodes], excludeEpoch: this.#epoch };
  }
}
