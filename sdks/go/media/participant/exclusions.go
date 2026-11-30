package participant

import "time"

// exclusionTTL is how long a node that failed for this client is left out of its joins.
const exclusionTTL = 60 * time.Second

// nodeExclusions are the nodes a participant leaves out of its next joins (spec 8.1, 8.6, S56). An
// exclusion names a failed placement, not a node id: Core keeps a node's id when it re-places the node
// on another Worker, and every re-placement bumps the topology epoch. So exclusions are kept with the
// topology_epoch of the join the node failed in, joins send it as exclude_epoch (the directory ignores
// the exclusions once the session's epoch is greater), and a join answering a greater epoch drops them.
type nodeExclusions struct {
	nodes map[string]time.Time // node id -> exclusion expiry
	epoch int64                // newest epoch seen (failed in, or answered by a join)
}

// add excludes nodeID, which failed in a join whose topology_epoch was epoch. A failure seen in an
// older epoch than one already known is not recorded: the node may have been re-placed since.
func (exclusions *nodeExclusions) add(nodeID string, epoch int64, now time.Time) {
	if epoch < exclusions.epoch {
		return
	}
	exclusions.observe(epoch)
	if exclusions.nodes == nil {
		exclusions.nodes = map[string]time.Time{}
	}
	exclusions.nodes[nodeID] = now.Add(exclusionTTL)
}

// observe drops the exclusions of an epoch older than the one a join answered with.
func (exclusions *nodeExclusions) observe(epoch int64) {
	if epoch > exclusions.epoch {
		clear(exclusions.nodes)
		exclusions.epoch = epoch
	}
}

// request lists the nodes still excluded (at most 32, the join limit) and their epoch (nil when none).
func (exclusions *nodeExclusions) request(now time.Time) ([]string, *int64) {
	out := make([]string, 0, len(exclusions.nodes))
	for node, until := range exclusions.nodes {
		if now.After(until) {
			delete(exclusions.nodes, node)
			continue
		}
		if len(out) < 32 {
			out = append(out, node)
		}
	}
	if len(out) == 0 {
		return out, nil
	}
	epoch := exclusions.epoch
	return out, &epoch
}
