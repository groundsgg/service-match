package gg.grounds.leaderboard

import com.fasterxml.jackson.databind.ObjectMapper
import gg.grounds.events.JetStreamPublisher
import gg.grounds.persistence.ScoreDelivery
import jakarta.annotation.PreDestroy
import jakarta.enterprise.context.ApplicationScoped
import jakarta.inject.Inject
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import org.eclipse.microprofile.config.inject.ConfigProperty
import org.jboss.logging.Logger

/** Sends a durable score over the deployment's configured transport. */
@ApplicationScoped
class LeaderboardClient
@Inject
constructor(
    @param:ConfigProperty(
        name = "grounds.match.leaderboard.url",
        defaultValue = "service-leaderboard:9000",
    )
    target: String,
    @param:ConfigProperty(name = "grounds.match.leaderboard.deadline-ms", defaultValue = "5000")
    private val deadlineMs: Long,
    @param:ConfigProperty(name = "grounds.match.leaderboard.transport", defaultValue = "http")
    private val transport: String = "http",
    private val stream: JetStreamPublisher? = null,
) {

    // LEADERBOARD_SERVICE_URL arrives as a bare host:port (the chart injects it
    // with no scheme) — java.net.http throws parsing that directly, so default
    // to http. Plaintext is fine: this is a pod-to-pod call inside the project's
    // own vCluster, which is the tenancy boundary.
    private val baseUri: URI = URI.create(if (target.contains("://")) target else "http://$target")

    private val http: HttpClient = HttpClient.newHttpClient()
    private val json = ObjectMapper()

    fun submitScore(delivery: ScoreDelivery): Boolean {
        val body =
            json.writeValueAsBytes(
                mapOf(
                    "playerId" to delivery.playerId.toString(),
                    "score" to delivery.score,
                    "mode" to "REPLACE",
                    "idempotencyKey" to delivery.eventId,
                    "revision" to delivery.revision,
                )
            )
        if (transport == "jetstream") {
            val outcome =
                checkNotNull(stream)
                    .publish("$STREAM_SUBJECT_PREFIX${delivery.boardId}", delivery.eventId, body)
            return outcome != JetStreamPublisher.Outcome.FAILED
        }
        check(transport == "http") { "Unsupported leaderboard transport" }
        val request =
            HttpRequest.newBuilder(baseUri.resolve("/v1/leaderboards/${delivery.boardId}/scores"))
                .timeout(Duration.ofMillis(deadlineMs))
                .header("Content-Type", "application/json")
                .apply { token()?.let { header("Authorization", "Bearer $it") } }
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build()
        val status = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()
        if (status != 200)
            log.warnf(
                "Score submission rejected (revision=%d, status=%d)",
                delivery.revision,
                status,
            )
        return status == 200
    }

    @PreDestroy
    fun close() {
        http.close()
    }

    /**
     * Read fresh on every call rather than cached: it is a projected volume the kubelet rotates,
     * and a token read once at startup would expire under this long-running process while
     * leaderboard writes quietly started failing auth hours later. A missing file (local dev, or a
     * service-leaderboard with auth disabled) just means the call goes out unauthenticated.
     */
    private fun token(): String? {
        val path = Path.of(System.getenv("GROUNDS_TOKEN_FILE") ?: DEFAULT_TOKEN_PATH)
        return try {
            if (Files.exists(path)) Files.readString(path).trim().ifEmpty { null } else null
        } catch (_: Exception) {
            null
        }
    }

    companion object {
        private const val DEFAULT_TOKEN_PATH = "/var/run/secrets/grounds/token"
        private const val STREAM_SUBJECT_PREFIX = "leaderboard.score.submitted."
        private val log: Logger = Logger.getLogger(LeaderboardClient::class.java)
    }
}
