package gg.grounds.events

import io.nats.client.Connection
import io.nats.client.JetStreamApiException
import io.nats.client.JetStreamOptions
import io.nats.client.PublishOptions
import jakarta.enterprise.context.ApplicationScoped
import jakarta.inject.Inject
import java.time.Duration
import org.eclipse.microprofile.config.inject.ConfigProperty
import org.jboss.logging.Logger

/**
 * A JetStream publish that reports what happened instead of throwing.
 *
 * Every caller has something better to do on failure than to fail: the result path falls back to
 * applying synchronously, the score worker schedules another attempt. So the three outcomes are a
 * value:
 * - [Outcome.STORED]: a stream acknowledged it.
 * - [Outcome.DUPLICATE]: a stream already had this message id, from an earlier attempt.
 * - [Outcome.FAILED]: nothing acknowledged it within the deadline: no stream for the subject (no
 *   responders), the broker unreachable, or the stream refused it (a full regional buffer answers
 *   "maximum bytes exceeded"). Whether it was stored is unknown, which is why every publish carries
 *   a message id and every consumer is idempotent.
 */
@ApplicationScoped
class JetStreamPublisher
@Inject
constructor(
    private val nats: NatsConnector,
    @param:ConfigProperty(name = "grounds.match.result.publish-timeout")
    private val timeout: Duration,
    @param:ConfigProperty(
        name = "grounds.match.score-delivery.stream",
        defaultValue = ScoreDeliveryStream.NAME,
    )
    private val scoreStream: String = ScoreDeliveryStream.NAME,
) {
    enum class Outcome {
        STORED,
        DUPLICATE,
        FAILED,
    }

    private data class Validation(
        val connection: Connection,
        val reconnects: Long,
        val checkedAt: Long,
    )

    @Volatile private var scoreValidation: Validation? = null

    fun publishScore(boardId: String, messageId: String, body: ByteArray): Outcome =
        publish(ScoreDeliveryStream.PREFIX + boardId, messageId, body, scoreStream)

    fun publish(subject: String, messageId: String, body: ByteArray): Outcome =
        publish(subject, messageId, body, null)

    private fun publish(
        subject: String,
        messageId: String,
        body: ByteArray,
        expectedStream: String?,
    ): Outcome {
        val connection = nats.connection() ?: return Outcome.FAILED
        return try {
            val options = JetStreamOptions.builder().requestTimeout(timeout).build()
            val publishOptions = PublishOptions.builder().messageId(messageId)
            if (expectedStream != null) {
                check(connection.status == Connection.Status.CONNECTED)
                val reconnects = connection.statistics.reconnects
                val now = System.nanoTime()
                val validated = scoreValidation
                if (
                    validated?.connection !== connection ||
                        validated.reconnects != reconnects ||
                        now - validated.checkedAt >= VALIDATION_NANOS
                ) {
                    val config =
                        connection
                            .jetStreamManagement(options)
                            .getStreamInfo(expectedStream)
                            .configuration
                    check(ScoreDeliveryStream.accepts(config, expectedStream)) {
                        "Incompatible score delivery stream"
                    }
                    scoreValidation = Validation(connection, reconnects, now)
                }
                publishOptions.expectedStream(expectedStream)
            }
            val ack =
                connection.jetStream(options).publish(subject, null, body, publishOptions.build())
            check(expectedStream == null || ack.stream == expectedStream) {
                "Unexpected score delivery PubAck stream"
            }
            if (ack.isDuplicate) Outcome.DUPLICATE else Outcome.STORED
        } catch (e: JetStreamApiException) {
            if (expectedStream != null) scoreValidation = null
            LOG.warnf(
                "Stream refused the publish (subject=%s, msgId=%s, code=%d): %s",
                subject,
                messageId,
                e.apiErrorCode,
                e.message,
            )
            Outcome.FAILED
        } catch (e: Exception) {
            if (expectedStream != null) scoreValidation = null
            LOG.warnf(
                "Publish not acknowledged (subject=%s, msgId=%s): %s",
                subject,
                messageId,
                e.message,
            )
            Outcome.FAILED
        }
    }

    private companion object {
        val VALIDATION_NANOS = Duration.ofSeconds(1).toNanos()
        val LOG: Logger = Logger.getLogger(JetStreamPublisher::class.java)
    }
}
