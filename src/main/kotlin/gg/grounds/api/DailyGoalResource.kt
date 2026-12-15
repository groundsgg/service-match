package gg.grounds.api

import gg.grounds.persistence.DailyGoal
import gg.grounds.persistence.DailyGoals
import io.smallrye.common.annotation.Blocking
import jakarta.inject.Inject
import jakarta.ws.rs.GET
import jakarta.ws.rs.Path
import jakarta.ws.rs.PathParam
import jakarta.ws.rs.Produces
import jakarta.ws.rs.core.MediaType
import java.time.Instant
import org.eclipse.microprofile.openapi.annotations.security.SecurityRequirement

data class DailyGoalResponse(val goals: List<DailyGoal>)

@Path("/v1/match/players/{playerId}/daily-goals")
@Produces(MediaType.APPLICATION_JSON)
@SecurityRequirement(name = "bearerAuth")
class DailyGoalResource @Inject constructor(private val goals: DailyGoals) {
    @GET
    @Blocking
    fun get(@PathParam("playerId") playerId: String?): DailyGoalResponse =
        DailyGoalResponse(goals.read(parsePlayerId(playerId), Instant.now()))
}
