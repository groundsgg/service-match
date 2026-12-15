package gg.grounds.persistence

import gg.grounds.domain.PlayerPlacement
import jakarta.enterprise.context.ApplicationScoped
import jakarta.inject.Inject
import java.sql.Connection
import java.time.Instant
import java.time.ZoneOffset.UTC
import java.util.UUID
import javax.sql.DataSource
import org.eclipse.microprofile.config.inject.ConfigProperty

data class DailyGoal(
    val gameId: String,
    val textKey: String,
    val progress: Int,
    val target: Int,
    val xp: Int,
    val credited: Boolean,
    val expiresAt: String,
)

@ApplicationScoped
class DailyGoals
@Inject
constructor(
    private val database: DataSource,
    @param:ConfigProperty(name = "grounds.match.daily-goals.enabled") private val enabled: Boolean,
) {
    fun read(player: UUID, now: Instant): List<DailyGoal> {
        if (!enabled) return emptyList()
        val day = now.atZone(UTC).toLocalDate()
        val expiresAt = day.plusDays(1).atStartOfDay(UTC).toInstant().toString()
        return database.connection.use { c ->
            c.prepareStatement(
                    """
                SELECT d.game_id, d.text_key, coalesce(p.progress, 0), d.target, d.xp, x.player_id IS NOT NULL
                FROM (
                    SELECT DISTINCT ON (game_id) * FROM daily_goal_definition
                    WHERE effective_from <= ? ORDER BY game_id, effective_from DESC
                ) d
                LEFT JOIN daily_goal_progress p ON p.game_id=d.game_id AND p.player_id=? AND p.goal_day=?
                LEFT JOIN daily_goal_xp x ON (x.player_id,x.goal_day,x.game_id)=(p.player_id,p.goal_day,p.game_id)
                ORDER BY d.game_id
            """
                )
                .use { ps ->
                    ps.setObject(1, day)
                    ps.setObject(2, player)
                    ps.setObject(3, day)
                    ps.executeQuery().use { rows ->
                        buildList {
                            while (rows.next()) add(
                                DailyGoal(
                                    rows.getString(1),
                                    rows.getString(2),
                                    rows.getInt(3),
                                    rows.getInt(4),
                                    rows.getInt(5),
                                    rows.getBoolean(6),
                                    expiresAt,
                                )
                            )
                        }
                    }
                }
        }
    }

    /** Called only by the transaction which closed this match. Lock players in rating order. */
    fun record(
        c: Connection,
        match: UUID,
        mode: String,
        placements: List<PlayerPlacement>,
        reason: String,
        endedAt: Instant,
    ) {
        if (!enabled || reason != "normal_finish") return
        val game =
            when {
                mode == "bedwars-squads" || mode == "bedwars-2x1" -> "bedwars"
                mode == "duel" || DUEL.matches(mode) -> "duel"
                else -> return
            }
        val players =
            if (game == "duel") {
                if (
                    placements.size != 2 ||
                        placements[0].playerId == placements[1].playerId ||
                        placements.none { it.placement == 2 }
                )
                    return
                listOf(placements.singleOrNull { it.placement == 1 }?.playerId ?: return)
            } else placements.map { it.playerId }.distinct().sorted()
        val day = endedAt.atZone(UTC).toLocalDate()
        // The upsert serializes simultaneous finishes. Only the transaction advancing
        // progress to the target gets a row back to credit.
        c.prepareStatement(
                """
            WITH definition AS (
                SELECT target,xp FROM daily_goal_definition
                WHERE game_id=? AND effective_from<=? ORDER BY effective_from DESC LIMIT 1
            ), advanced AS (
                INSERT INTO daily_goal_progress AS p (player_id,goal_day,game_id,progress)
                SELECT ?,?,?,1 FROM definition
                ON CONFLICT (player_id,goal_day,game_id) DO UPDATE SET progress=p.progress+1
                WHERE p.progress < (SELECT target FROM definition)
                RETURNING *
            )
            INSERT INTO daily_goal_xp (player_id,goal_day,game_id,xp,match_id)
            SELECT player_id,goal_day,game_id,xp,? FROM advanced,definition WHERE progress=target
            ON CONFLICT (player_id,goal_day,game_id) DO NOTHING
        """
            )
            .use { ps ->
                for (player in players) {
                    ps.setString(1, game)
                    ps.setObject(2, day)
                    ps.setObject(3, player)
                    ps.setObject(4, day)
                    ps.setString(5, game)
                    ps.setObject(6, match)
                    ps.addBatch()
                }
                ps.executeBatch()
            }
    }

    private companion object {
        val DUEL = Regex("duel-[a-z0-9-]+-(ranked|casual)")
    }
}
