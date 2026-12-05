package gg.grounds.persistence

import jakarta.enterprise.context.ApplicationScoped
import jakarta.inject.Inject
import java.time.Duration
import java.util.UUID
import javax.sql.DataSource
import org.eclipse.microprofile.config.inject.ConfigProperty

data class ScoreDelivery(
    val revision: Long,
    val matchId: UUID,
    val playerId: UUID,
    val boardId: String,
    val score: Long,
    val attempts: Long,
    val leaseToken: UUID,
) {
    val eventId: String
        get() = "$matchId:$playerId:$boardId"
}

@ApplicationScoped
class ScoreDeliveryOutbox
@Inject
constructor(
    private val dataSource: DataSource,
    @param:ConfigProperty(name = "grounds.match.leaderboard.transport")
    private val transport: String,
) {
    /** One autocommit statement. The row lock is released before the worker calls the network. */
    fun claim(lease: Duration): ScoreDelivery? =
        dataSource.connection.use { c ->
            c.prepareStatement(
                    """
                    WITH candidate AS (
                        SELECT o.revision FROM score_delivery_outbox o
                        WHERE o.transport = ? AND o.delivered_at IS NULL AND o.available_at <= now()
                        AND NOT EXISTS (
                            SELECT 1 FROM score_delivery_outbox older
                            WHERE older.player_id = o.player_id AND older.board_id = o.board_id
                            AND older.revision < o.revision AND older.delivered_at IS NULL
                        )
                        ORDER BY o.available_at, o.revision
                        LIMIT 1 FOR UPDATE OF o SKIP LOCKED
                    )
                    UPDATE score_delivery_outbox o SET lease_token = ?, attempts = attempts + 1,
                        available_at = now() + ? * interval '1 millisecond'
                    FROM candidate WHERE o.revision = candidate.revision
                    RETURNING o.revision, match_id, player_id, board_id, score, attempts
                    """
                        .trimIndent()
                )
                .use { ps ->
                    val token = UUID.randomUUID()
                    ps.setString(1, transport)
                    ps.setObject(2, token)
                    ps.setLong(3, lease.toMillis())
                    ps.executeQuery().use { rs ->
                        if (!rs.next()) return null
                        ScoreDelivery(
                            rs.getLong(1),
                            rs.getObject(2, UUID::class.java),
                            rs.getObject(3, UUID::class.java),
                            rs.getString(4),
                            rs.getLong(5),
                            rs.getLong(6),
                            token,
                        )
                    }
                }
        }

    /**
     * Completion records the transport acknowledgement. Only the current owner can release a row.
     */
    fun complete(delivery: ScoreDelivery): Boolean =
        dataSource.connection.use { c ->
            c.prepareStatement(
                    "UPDATE score_delivery_outbox SET delivered_at = now(), lease_token = NULL WHERE revision = ? AND lease_token = ?"
                )
                .use { ps ->
                    ps.setLong(1, delivery.revision)
                    ps.setObject(2, delivery.leaseToken)
                    ps.executeUpdate() == 1
                }
        }

    fun retry(delivery: ScoreDelivery, delay: Duration): Boolean =
        dataSource.connection.use { c ->
            c.prepareStatement(
                    """UPDATE score_delivery_outbox SET available_at = now() + ? * interval '1 millisecond', lease_token = NULL
               WHERE revision = ? AND lease_token = ?"""
                )
                .use { ps ->
                    ps.setLong(1, delay.toMillis())
                    ps.setLong(2, delivery.revision)
                    ps.setObject(3, delivery.leaseToken)
                    ps.executeUpdate() == 1
                }
        }

    fun oldestPendingSeconds(): Long =
        dataSource.connection.use { c ->
            c.createStatement().use { s ->
                s.executeQuery(
                        "SELECT EXTRACT(epoch FROM now() - MIN(created_at))::bigint FROM score_delivery_outbox WHERE delivered_at IS NULL"
                    )
                    .use { rs ->
                        check(rs.next())
                        rs.getLong(1).coerceAtLeast(0)
                    }
            }
        }

    fun prune(retention: Duration, limit: Int): Int =
        dataSource.connection.use { c ->
            c.prepareStatement(
                    """DELETE FROM score_delivery_outbox WHERE revision IN (
               SELECT revision FROM score_delivery_outbox
               WHERE delivered_at < now() - ? * interval '1 millisecond'
               ORDER BY delivered_at LIMIT ? FOR UPDATE SKIP LOCKED)"""
                )
                .use { ps ->
                    ps.setLong(1, retention.toMillis())
                    ps.setInt(2, limit)
                    ps.executeUpdate()
                }
        }
}
