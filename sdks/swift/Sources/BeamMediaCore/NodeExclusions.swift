import Foundation

/// Nodes a client leaves out of its next directory joins (docs/media-delivery.md 8.1, 8.6, S56).
///
/// An exclusion names a failed placement, not a node id: Core keeps a node's id when it re-places the
/// node on another Worker, and every re-placement bumps the topology epoch. So exclusions are kept with
/// the `topology_epoch` of the join the node failed in, joins send it as `exclude_epoch` (the directory
/// ignores the exclusions once the session's epoch is greater), and a join answering a greater epoch
/// drops them.
public struct NodeExclusions: Sendable {
    public private(set) var nodes: [String] = []
    /// The `topology_epoch` the excluded nodes failed in (nil when none is excluded).
    public var epoch: Int? { nodes.isEmpty ? nil : newestEpoch }
    /// Newest epoch seen (failed in, or answered by a join): the excluded nodes failed in it.
    private var newestEpoch = 0

    public init() {}

    /// Excludes `nodeId`, which failed in a join whose `topology_epoch` was `epoch`. A failure seen
    /// in an older epoch than one already known is not recorded: the node may have been re-placed since.
    public mutating func add(_ nodeId: String, epoch: Int) {
        if epoch < newestEpoch { return }
        observe(epoch)
        if !nodes.contains(nodeId) { nodes.append(nodeId) }
        if nodes.count > 32 { nodes.removeFirst(nodes.count - 32) }
    }

    /// Excludes `nodeId` (failed in `epoch`) unless the client's connection to it is still `connected`. A
    /// reconnect attempt that failed elsewhere (a WHIP resource after the re-join) says nothing about a node
    /// whose WHEP connection is up, and excluding it at the current epoch leaves the client no origin: the
    /// directory answers `topology_pending` until the deadline.
    public mutating func addFailed(_ nodeId: String, epoch: Int, connected: Bool) {
        if !connected { add(nodeId, epoch: epoch) }
    }

    /// A join answered `epoch`: exclusions of an older epoch name no current placement.
    public mutating func observe(_ epoch: Int) {
        if epoch > newestEpoch {
            nodes.removeAll()
            newestEpoch = epoch
        }
    }

    public func contains(_ nodeId: String) -> Bool { nodes.contains(nodeId) }

    public mutating func removeAll() { nodes.removeAll() }
}
