package network.beam.media.contracts

/**
 * Nodes a client leaves out of its next directory joins (docs/media-delivery.md 8.1, 8.6, S56).
 *
 * An exclusion names a failed placement, not a node id: Core keeps a node's id when it re-places the
 * node on another Worker, and every re-placement bumps the topology epoch. So exclusions are kept with
 * the `topology_epoch` of the join the node failed in, joins send it as `exclude_epoch` (the directory
 * ignores the exclusions once the session's epoch is greater), and a join answering a greater epoch
 * drops them.
 */
class NodeExclusions {
    private val excluded = ArrayList<String>()
    /** Newest epoch seen (failed in, or answered by a join): the excluded nodes failed in it. */
    private var newestEpoch = 0L

    /** The excluded node ids (at most 32, the join limit). */
    val nodes: List<String> get() = excluded.toList()

    /** The `topology_epoch` the excluded nodes failed in, null when none is excluded. */
    val epoch: Long? get() = if (excluded.isEmpty()) null else newestEpoch

    /**
     * Excludes [nodeId], which failed in a join whose `topology_epoch` was [epoch]. A failure seen in an
     * older epoch than one already known is not recorded: the node may have been re-placed since.
     */
    fun add(nodeId: String, epoch: Long) {
        if (epoch < newestEpoch) return
        observe(epoch)
        if (nodeId !in excluded) excluded += nodeId
        while (excluded.size > 32) excluded.removeAt(0)
    }

    /**
     * Excludes [nodeId] (failed in [epoch]) unless the client's connection to it is still [connected]. A
     * reconnect attempt that failed elsewhere (a WHIP resource after the re-join) says nothing about a node
     * whose WHEP connection is up, and excluding it at the current epoch leaves the client no origin: the
     * directory answers `topology_pending` until the deadline.
     */
    fun addFailed(nodeId: String, epoch: Long, connected: Boolean) {
        if (!connected) add(nodeId, epoch)
    }

    /** A join answered [epoch]: exclusions of an older epoch name no current placement. */
    fun observe(epoch: Long) {
        if (epoch > newestEpoch) {
            excluded.clear()
            newestEpoch = epoch
        }
    }

    operator fun contains(nodeId: String): Boolean = nodeId in excluded

    fun clear() = excluded.clear()
}
