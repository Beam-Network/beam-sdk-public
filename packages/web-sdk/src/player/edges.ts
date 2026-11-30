/**
 * The ranked edges of a broadcast (join response `hls.edges`) and which one
 * serves the player now. Every HLS node serves the same paths under
 * `/v1/hls/<session_id>/` (docs/media-delivery.md section 12), so failing over
 * is rewriting the origin of a request; playback credentials (`pc=`) are valid
 * on every edge of the session (section 12.1).
 */

import type { JoinEndpoint } from "../media/directory.js";

export class EdgeSet {
  #edges: JoinEndpoint[] = [];
  #index = 0;
  readonly #failed = new Set<string>();
  #switches = 0;

  constructor(edges: readonly JoinEndpoint[]) {
    this.update(edges);
  }

  get current(): JoinEndpoint | undefined {
    return this.#edges[this.#index];
  }

  get size(): number {
    return this.#edges.length;
  }

  /** Edge changes since the player started (QoE `edge_switches`). */
  get switches(): number {
    return this.#switches;
  }

  /** Node ids that failed for this player, sent as `exclude_node_ids` on the next join. */
  get failed(): ReadonlySet<string> {
    return this.#failed;
  }

  /**
   * Takes a newer ranking. Stays on the current edge when it is still listed
   * (no needless switch); otherwise moves to the best one.
   */
  update(edges: readonly JoinEndpoint[]): boolean {
    const sorted = [...edges].sort((left, right) => left.rank - right.rank);
    const currentId = this.current?.node_id;
    this.#edges = sorted;
    const keep = currentId === undefined ? -1 : sorted.findIndex((edge) => edge.node_id === currentId);
    const healthy = sorted.findIndex((edge) => !this.#failed.has(edge.node_id));
    const next = keep >= 0 ? keep : Math.max(0, healthy);
    const switched = currentId !== undefined && sorted[next]?.node_id !== currentId;
    this.#index = next;
    if (switched) this.#switches += 1;
    return switched;
  }

  /** Marks the current edge failed and moves to the next healthy one; false when none is left. */
  fail(nodeId = this.current?.node_id): boolean {
    if (nodeId) this.#failed.add(nodeId);
    if (this.current && this.current.node_id !== nodeId) return true;
    for (let step = 1; step <= this.#edges.length; step += 1) {
      const index = (this.#index + step) % this.#edges.length;
      const edge = this.#edges[index];
      if (edge && !this.#failed.has(edge.node_id)) {
        this.#index = index;
        this.#switches += 1;
        return true;
      }
    }
    return false;
  }

  /** Forgets failures (after a re-join gave a fresh ranking). */
  clearFailures(): void {
    this.#failed.clear();
  }

  /** `url` with the origin of the current edge. */
  rewrite(url: string): string {
    const edge = this.current;
    if (!edge) return url;
    try {
      const target = new URL(url);
      const origin = new URL(edge.url);
      target.protocol = origin.protocol;
      // Setting `host` without a port keeps the old one (WHATWG URL): an edge on the default port
      // after one on :8443 would be reached on :8443. Set the hostname and the port each.
      target.hostname = origin.hostname;
      target.port = origin.port;
      return target.toString();
    } catch {
      return url;
    }
  }
}
