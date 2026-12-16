package gg.grounds.api

import gg.grounds.domain.MatchRecordRepository
import gg.grounds.domain.PlayerPlacement
import gg.grounds.persistence.DailyGoals
import gg.grounds.persistence.ValkeyQueueIT
import io.quarkus.test.common.QuarkusTestResource
import io.quarkus.test.junit.QuarkusTest
import io.restassured.RestAssured.given
import jakarta.inject.Inject
import java.time.Instant
import java.util.UUID
import java.util.concurrent.Executors
import javax.sql.DataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

@QuarkusTest
@QuarkusTestResource(ValkeyQueueIT.PostgresResource::class)
@QuarkusTestResource(ValkeyQueueIT.ValkeyResource::class)
class DailyGoalsTest {
    @Inject lateinit var matches: MatchRecordRepository
    @Inject lateinit var results: ResultService
    @Inject lateinit var database: DataSource

    private val player = UUID.randomUUID()
    private val rival = UUID.randomUUID()
    private val placements = listOf(PlayerPlacement(player, 1), PlayerPlacement(rival, 2))
    private val end = Instant.parse("2026-12-14T23:59:59Z")

    private fun form(mode: String) =
        UUID.randomUUID().also { matches.recordMatch(it, mode, false, listOf(player, rival)) }

    private fun read(game: String, at: Instant = end, id: UUID = player) =
        DailyGoals(database, true).read(id, at).single { it.gameId == game }

    @Test
    fun `parallel finishes cap progress and credit once across retries and restarts`() {
        val ids = List(4) { form(if (it % 2 == 0) "bedwars-squads" else "bedwars-2x1") }
        ids.take(2).forEach { results.applySubmitted(it, placements, "normal_finish", end) }
        assertFalse(read("bedwars").credited)
        Executors.newFixedThreadPool(2).use { pool ->
            ids.drop(2)
                .map { id ->
                    pool.submit { results.applySubmitted(id, placements, "normal_finish", end) }
                }
                .forEach { it.get() }
        }
        assertFalse(
            results
                .applySubmitted(ids.first(), placements, "normal_finish", end.plusSeconds(1))
                .applied
        )
        val goal = read("bedwars")
        assertEquals(3, goal.progress)
        assertTrue(goal.credited)
        assertEquals("2026-12-15T00:00:00Z", goal.expiresAt)
        assertEquals(0, read("bedwars", end.plusSeconds(1)).progress)
        database.connection.use { c ->
            c.prepareStatement("SELECT count(*),sum(xp) FROM daily_goal_xp WHERE player_id=?").use {
                it.setObject(1, player)
                it.executeQuery().use { rows ->
                    rows.next()
                    assertEquals(1, rows.getInt(1))
                    assertEquals(150, rows.getInt(2))
                }
            }
        }
    }

    @Test
    fun `only unambiguous regular duel victories count`() {
        fun submit(rows: List<PlayerPlacement>, reason: String = "normal_finish") =
            results.applySubmitted(form("duel-sword-ranked"), rows, reason, end)
        submit(placements, "abandoned")
        submit(placements.map { it.copy(placement = 1) })
        submit(placements.take(1))
        assertEquals(0, read("duel").progress)
        submit(placements)
        assertEquals(1, read("duel").progress)
        assertEquals(0, read("duel", id = rival).progress)
        assertTrue(DailyGoals(database, false).read(player, end).isEmpty())
    }

    @Test
    fun `synchronous results are visible through the batch route`() {
        results.report(form("duel-sword-casual"), placements, "normal_finish")
        val response =
            given()
                .get("/v1/match/players/$player/daily-goals")
                .then()
                .statusCode(200)
                .extract()
                .jsonPath()
        assertEquals(1, response.getInt("goals.find { it.gameId == 'duel' }.progress"))
        assertEquals(0, response.getInt("goals.find { it.gameId == 'bedwars' }.progress"))
    }
}
