package network.beam.media

import network.beam.media.contracts.MediaTransport
import network.beam.media.contracts.NodeExclusions
import network.beam.media.contracts.joinRequestJson
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

/** Directory exclusions name failed placements (docs/media-delivery.md 8.6, S56). */
class NodeExclusionsTest {
    @Test
    fun exclusionLastsUntilANewerEpoch() {
        val exclusions = NodeExclusions()
        exclusions.add("sfu-1", 3)
        exclusions.add("sfu-1", 3) // a later retry of the same recovery
        assertEquals(listOf("sfu-1"), exclusions.nodes)
        assertEquals(3L, exclusions.epoch)
        exclusions.observe(3)
        assertTrue("sfu-1" in exclusions)
        exclusions.observe(5) // a join answered after Core re-placed the node
        assertFalse("sfu-1" in exclusions)
        assertNull(exclusions.epoch)
    }

    @Test
    fun newestEpochOnly() {
        val exclusions = NodeExclusions()
        exclusions.add("relay-a", 4)
        exclusions.add("relay-b", 3) // failed in an older view: that placement is gone already
        assertEquals(listOf("relay-a"), exclusions.nodes)
        exclusions.add("relay-c", 6)
        assertEquals(listOf("relay-c"), exclusions.nodes)
        assertEquals(6L, exclusions.epoch)
    }

    @Test
    fun aNodeStillConnectedIsNotExcluded() {
        val exclusions = NodeExclusions()
        exclusions.addFailed("sfu-1", 5, connected = true)
        assertTrue(exclusions.nodes.isEmpty())
        assertNull(exclusions.epoch)
        exclusions.addFailed("sfu-1", 5, connected = false)
        assertEquals(listOf("sfu-1"), exclusions.nodes)
        assertEquals(5L, exclusions.epoch)
    }

    @Test
    fun joinRequestCarriesExcludeEpochWithExclusionsOnly() {
        val excluding = joinRequestJson(MediaTransport.RTC, emptyList(), listOf("sfu-1"), 3)
        assertTrue(excluding.contains("\"exclude_node_ids\":[\"sfu-1\"],\"exclude_epoch\":3"))
        assertFalse(joinRequestJson(MediaTransport.RTC, emptyList(), emptyList(), 3).contains("exclude_epoch"))
    }
}
