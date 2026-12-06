package gg.grounds.api

import gg.grounds.domain.MatchRecordRepository
import gg.grounds.domain.PlayerPlacement
import gg.grounds.domain.Rating
import gg.grounds.domain.RatingRepository
import gg.grounds.persistence.ScoreDelivery
import gg.grounds.persistence.ScoreDeliveryOutbox
import gg.grounds.persistence.ValkeyQueueIT
import io.quarkus.test.common.QuarkusTestResource
import io.quarkus.test.junit.QuarkusTest
import jakarta.inject.Inject
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource
import kotlin.math.roundToLong
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

@QuarkusTest
@QuarkusTestResource(ValkeyQueueIT.PostgresResource::class)
@QuarkusTestResource(ValkeyQueueIT.ValkeyResource::class)
class ResultServiceLeaderboardTest {
    @Inject lateinit var matches: MatchRecordRepository
    @Inject lateinit var ratings: RatingRepository
    @Inject lateinit var results: ResultService
    @Inject lateinit var outbox: ScoreDeliveryOutbox
    @Inject lateinit var database: DataSource

    private val placements =
        listOf(PlayerPlacement(UUID.randomUUID(), 1), PlayerPlacement(UUID.randomUUID(), 2))
    private val lease = Duration.ofMinutes(1)

    @BeforeEach
    fun clearOutbox() {
        database.connection.use { c ->
            c.createStatement().use { it.execute("TRUNCATE score_delivery_outbox") }
        }
    }

    private fun form(ranked: Boolean = true): UUID =
        UUID.randomUUID().also { id ->
            matches.recordMatch(id, "duel", ranked, placements.map { it.playerId })
        }

    @Test
    fun `a ranked result queues the stored scores once even when replayed`() {
        val id = form()
        assertTrue(results.report(id, placements, "normal_finish").rated)
        assertFalse(results.report(id, placements, "normal_finish").applied)
        val deliveries = List(2) { outbox.claim(lease)!! }
        assertEquals(placements.map { it.playerId }.toSet(), deliveries.map { it.playerId }.toSet())
        for (row in deliveries) {
            val rating = ratings.find(row.playerId, "duel")!!
            assertEquals(1, rating.gamesPlayed)
            assertEquals(((rating.rating.display + 25) * 100).roundToLong(), row.score)
            assertEquals("$id:${row.playerId}:duel", row.eventId)
        }
        assertNull(outbox.claim(lease))
    }

    @Test
    fun `a worker cannot claim a pending score for a different transport`() {
        val first = form()
        val second = form()
        results.applySubmitted(first, placements, "normal_finish")
        results.applySubmitted(second, placements, "normal_finish")
        database.connection.use { c ->
            c.prepareStatement(
                    "UPDATE score_delivery_outbox SET transport = 'jetstream' WHERE match_id = ?"
                )
                .use {
                    it.setObject(1, first)
                    it.executeUpdate()
                }
        }
        assertNull(outbox.claim(lease))
        val core = ScoreDeliveryOutbox(database, "jetstream")
        repeat(2) {
            val delivery = core.claim(lease)!!
            assertEquals(first, delivery.matchId)
            assertTrue(core.complete(delivery))
        }
        assertNull(core.claim(lease))
        assertEquals(second, outbox.claim(lease)!!.matchId)
    }

    @Test
    fun `an unranked match has no pending scores`() {
        assertFalse(results.report(form(false), placements, "normal_finish").rated)
        assertNull(outbox.claim(lease))
    }

    @Test
    fun `an outbox insert failure rolls back the result and all rating writes`() {
        val id = form()
        // Force a real constraint failure after the match is closed and the rating is written.
        database.connection.use { c ->
            c.prepareStatement(
                    "INSERT INTO score_delivery_outbox (match_id, player_id, board_id, score, transport) VALUES (?, ?, 'duel', 1, 'http')"
                )
                .use {
                    it.setObject(1, id)
                    it.setObject(2, placements.maxOf { p -> p.playerId })
                    it.executeUpdate()
                }
        }
        assertThrows<Exception> { results.applySubmitted(id, placements, "normal_finish") }
        assertFalse(matches.findMatch(id)!!.ended)
        placements.forEach { assertNull(ratings.find(it.playerId, "duel")) }
        val remaining = outbox.claim(lease)!!
        assertEquals(1, remaining.score)
        assertNull(outbox.claim(lease))
    }

    @Test
    fun `concurrent claims fence owners and older retries block only their player and board`() {
        val first = form()
        val second = form()
        results.applySubmitted(first, placements, "normal_finish")
        results.applySubmitted(
            second,
            placements.reversed().mapIndexed { i, p -> p.copy(placement = i + 1) },
            "normal_finish",
        )

        val start = CountDownLatch(1)
        val claimed =
            Executors.newFixedThreadPool(4).use { pool ->
                val calls =
                    List(8) {
                        pool.submit<ScoreDelivery?> {
                            start.await()
                            outbox.claim(lease)
                        }
                    }
                start.countDown()
                calls.mapNotNull { it.get(10, TimeUnit.SECONDS) }
            }
        assertEquals(2, claimed.size)
        assertEquals(setOf(first), claimed.map { it.matchId }.toSet())
        val (failed, successful) = claimed
        assertTrue(outbox.retry(failed, Duration.ofDays(1)))
        assertTrue(outbox.complete(successful))
        val next = outbox.claim(lease)!!
        assertEquals(second, next.matchId)
        assertEquals(successful.playerId, next.playerId)
        assertTrue(next.revision > successful.revision)
        assertTrue(outbox.complete(next))
        assertNull(outbox.claim(lease))

        database.connection.use { c ->
            c.createStatement().use { s ->
                s.executeUpdate(
                    "UPDATE score_delivery_outbox SET available_at = now(), created_at = now() - interval '20 days', delivered_at = delivered_at - interval '20 days'"
                )
            }
        }
        assertEquals(1, outbox.prune(Duration.ofDays(8), 1))
        assertEquals(1, outbox.prune(Duration.ofDays(8), 1))
        assertTrue(outbox.oldestPendingSeconds() >= Duration.ofDays(20).seconds)
        val retried = outbox.claim(lease)!!
        assertEquals(failed.eventId, retried.eventId)
        assertFalse(outbox.complete(failed))
        assertFalse(outbox.retry(failed, Duration.ZERO))
        assertTrue(outbox.complete(retried))
        assertEquals(second, outbox.claim(lease)!!.matchId)
    }

    @Test
    fun `board scores below the floor map to zero`() {
        assertEquals(0, Rating(mu = -50.0, sigma = 8.333).boardScore)
    }
}
