package gg.grounds.events

import gg.grounds.leaderboard.LeaderboardClient
import gg.grounds.persistence.ScoreDeliveryOutbox
import io.micrometer.core.instrument.MeterRegistry
import io.quarkus.scheduler.Scheduled
import jakarta.enterprise.context.ApplicationScoped
import jakarta.inject.Inject
import java.time.Duration
import java.util.concurrent.atomic.AtomicLong
import org.eclipse.microprofile.config.inject.ConfigProperty
import org.jboss.logging.Logger

@ApplicationScoped
class ScoreDeliveryWorker
@Inject
constructor(
    private val outbox: ScoreDeliveryOutbox,
    private val leaderboard: LeaderboardClient,
    private val registry: MeterRegistry,
    @param:ConfigProperty(name = "grounds.match.score-delivery.batch-size")
    private val batchSize: Int,
    @param:ConfigProperty(name = "grounds.match.score-delivery.lease") private val lease: Duration,
    @param:ConfigProperty(name = "grounds.match.score-delivery.retry-delay")
    private val initialDelay: Duration,
    @param:ConfigProperty(name = "grounds.match.score-delivery.retention")
    private val retention: Duration,
) {
    private val oldestPending = AtomicLong()

    init {
        require(
            batchSize > 0 &&
                lease.toMillis() > 0 &&
                initialDelay.toMillis() in 1..MAX_DELAY_MS &&
                retention.toMillis() > 0
        )
        registry.gauge("match.score.delivery.oldest.pending.seconds", oldestPending)
    }

    // Synchronous scheduled methods run on the Quarkus worker pool. Claim one row immediately
    // before each publish so batching cannot consume the leases of rows waiting to be sent.
    @Scheduled(
        every = "{grounds.match.score-delivery.interval}",
        concurrentExecution = Scheduled.ConcurrentExecution.SKIP,
    )
    fun poll() {
        oldestPending.set(outbox.oldestPendingSeconds())
        repeat(batchSize) {
            val delivery = outbox.claim(lease) ?: return
            val accepted =
                try {
                    leaderboard.submitScore(delivery)
                } catch (e: Exception) {
                    if (e is InterruptedException) Thread.currentThread().interrupt()
                    LOG.warnf(
                        "Score delivery failed (revision=%d, attempt=%d, reason=%s)",
                        delivery.revision,
                        delivery.attempts,
                        e.javaClass.simpleName,
                    )
                    false
                }
            if (accepted) {
                outbox.complete(delivery)
            } else {
                val factor = 1L shl (delivery.attempts - 1).coerceIn(0, 20).toInt()
                val delay =
                    Duration.ofMillis((initialDelay.toMillis() * factor).coerceAtMost(MAX_DELAY_MS))
                outbox.retry(delivery, delay)
                registry.counter("match.score.delivery.failed").increment()
            }
        }
    }

    @Scheduled(
        every = "{grounds.match.score-delivery.cleanup-interval}",
        concurrentExecution = Scheduled.ConcurrentExecution.SKIP,
    )
    fun cleanup() {
        outbox.prune(retention, 1000)
    }

    private companion object {
        const val MAX_DELAY_MS = 300_000L
        val LOG = Logger.getLogger(ScoreDeliveryWorker::class.java)
    }
}
