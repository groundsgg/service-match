package gg.grounds.events

import io.nats.client.api.DiscardPolicy
import io.nats.client.api.RetentionPolicy
import io.nats.client.api.StorageType
import io.nats.client.api.StreamConfiguration

internal object ScoreDeliveryStream {
    const val NAME = "LEADERBOARD_SCORE_DELIVERIES"
    const val PREFIX = "leaderboard.score.delivery."
    const val SUBJECT = "${PREFIX}>"

    fun accepts(config: StreamConfiguration, expectedName: String): Boolean =
        config.name == expectedName &&
            config.subjects == listOf(SUBJECT) &&
            config.retentionPolicy == RetentionPolicy.WorkQueue &&
            config.storageType == StorageType.File &&
            config.discardPolicy == DiscardPolicy.New &&
            config.maxAge.isZero &&
            config.maxBytes in 1..(128L * 1024 * 1024) &&
            config.maxMsgs == -1L &&
            config.maxMsgsPerSubject == -1L &&
            !config.allowMessageTtl &&
            !config.allowRollup &&
            config.subjectTransform == null
}
