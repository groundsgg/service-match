package gg.grounds.api

import gg.grounds.domain.MatchRecord
import gg.grounds.domain.MatchRecordRepository
import gg.grounds.domain.PlayerPlacement
import gg.grounds.domain.Rating
import gg.grounds.domain.RatingCalculator
import gg.grounds.domain.RatingRepository
import gg.grounds.domain.RatingTransition
import gg.grounds.domain.ResultOutcome
import gg.grounds.domain.TeamResult
import gg.grounds.persistence.ValkeyQueue
import jakarta.enterprise.context.ApplicationScoped
import jakarta.inject.Inject
import java.time.Instant
import java.util.UUID
import org.eclipse.microprofile.config.inject.ConfigProperty
import org.jboss.logging.Logger

class UnknownMatchException(matchId: String) : RuntimeException("unknown match: $matchId")

class NotInMatchException(playerId: UUID, matchId: UUID) :
    RuntimeException("player $playerId was not in match $matchId")

/**
 * Applies a match result to the ladder.
 *
 * Two things it refuses to do, and both matter:
 *
 * It will not accept a result for a match it never formed. The match record is written at claim
 * time, so an unknown id is not a race — it is a fabrication.
 *
 * It will not place a player who was not in the match. The roster is recorded at claim time too;
 * otherwise a gamemode could name any player it liked and move their rating.
 */
@ApplicationScoped
class ResultService
@Inject
constructor(
    private val matches: MatchRecordRepository,
    private val ratings: RatingRepository,
    private val calculator: RatingCalculator,
    private val queue: ValkeyQueue,
    @param:ConfigProperty(name = "grounds.match.rating.default-mu") private val defaultMu: Double,
    @param:ConfigProperty(name = "grounds.match.rating.default-sigma")
    private val defaultSigma: Double,
) {

    fun report(
        matchId: UUID,
        placements: List<PlayerPlacement>,
        terminationReason: String,
        submittedAt: Instant = Instant.now(),
    ): ResultOutcome {
        val match = validate(matchId, placements)

        // Cheap rejection before any maths: a replay is the common case on a
        // retry, and there is nothing to compute.
        if (match.ended) {
            return ResultOutcome(applied = false, rated = false)
        }

        return apply(
            match,
            placements,
            terminationReason,
            clearActive = true,
            endedAt = submittedAt,
        )
    }

    /**
     * The core writer's half of an asynchronous result (see `MatchResultConsumer`).
     *
     * Same checks and the same idempotent transaction as [report], minus the active-match cleanup:
     * that is regional Valkey state, which the regional runtime already cleared when it accepted
     * the result, and which the writer in core cannot reach.
     */
    fun applySubmitted(
        matchId: UUID,
        placements: List<PlayerPlacement>,
        terminationReason: String,
        submittedAt: Instant = Instant.now(),
    ): ResultOutcome {
        val match = validate(matchId, placements)
        if (match.ended) {
            return ResultOutcome(applied = false, rated = false)
        }
        return apply(
            match,
            placements,
            terminationReason,
            clearActive = false,
            endedAt = submittedAt,
        )
    }

    /**
     * The match as recorded at claim time, once the result is known to be about it: the match
     * exists and every placed player was in it. Throws otherwise.
     */
    fun validate(matchId: UUID, placements: List<PlayerPlacement>): MatchRecord {
        val match = matches.findMatch(matchId) ?: throw UnknownMatchException(matchId.toString())
        for (p in placements) {
            if (p.playerId !in match.playerIds) {
                throw NotInMatchException(p.playerId, matchId)
            }
        }
        return match
    }

    /**
     * The match is over, so no proxy may offer it as a rejoin any more. A Valkey hiccup costs a
     * stale offer for at most the match TTL, never the result itself, so this never throws.
     */
    fun clearActiveMatch(match: MatchRecord) {
        try {
            queue.endActive(match.matchId.toString(), match.playerIds.map(UUID::toString))
        } catch (e: Exception) {
            log.warn("Could not clear the players' active match (match=${match.matchId})", e)
        }
    }

    private fun apply(
        match: MatchRecord,
        placements: List<PlayerPlacement>,
        terminationReason: String,
        clearActive: Boolean,
        endedAt: Instant,
    ): ResultOutcome {
        val matchId = match.matchId

        // Ranked is decided when the match is formed, never by the reporter —
        // that is what stops a test workspace claiming its matches count.
        val transitions =
            if (match.ranked && placements.size >= 2) {
                computeRatings(match.modeId, placements)
            } else {
                if (!match.ranked) {
                    log.info("Unranked match, recording placements only (match=$matchId)")
                }
                emptyMap()
            }

        val outcome =
            matches.applyResult(
                matchId = matchId,
                modeId = match.modeId,
                placements = placements,
                ratedUpdates = transitions,
                terminationReason = terminationReason,
                endedAt = endedAt,
            )

        if (clearActive) clearActiveMatch(match)

        return outcome
    }

    private fun computeRatings(
        modeId: String,
        placements: List<PlayerPlacement>,
    ): Map<UUID, RatingTransition> {
        val before =
            placements.associate { p ->
                p.playerId to
                    (ratings.find(p.playerId, modeId)?.rating ?: Rating(defaultMu, defaultSigma))
            }

        // One player per team: the matchmaker's teams are a matter for the game,
        // but the ladder rates individuals. Players who tied share a placement,
        // and Weng-Lin handles that natively.
        val teams = placements.map { TeamResult(listOf(it.playerId.toString()), it.placement) }
        val ratingsByKey = before.entries.associate { (id, r) -> id.toString() to r }

        val after = calculator.rate(teams, ratingsByKey)

        return placements.associate { p ->
            val key = p.playerId.toString()
            p.playerId to
                RatingTransition(before = before.getValue(p.playerId), after = after.getValue(key))
        }
    }

    companion object {
        private val log: Logger = Logger.getLogger(ResultService::class.java)
    }
}
