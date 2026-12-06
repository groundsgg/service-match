package gg.grounds.leaderboard

import com.fasterxml.jackson.databind.ObjectMapper
import com.sun.net.httpserver.HttpServer
import gg.grounds.persistence.ScoreDelivery
import java.io.IOException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.util.UUID
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class LeaderboardClientTest {
    private val delivery =
        ScoreDelivery(
            7,
            UUID.randomUUID(),
            UUID.randomUUID(),
            "bedwars.solos",
            1400,
            1,
            UUID.randomUUID(),
        )

    @Test
    fun `a disconnected destination signals failure to the worker`() {
        val client = LeaderboardClient("127.0.0.1:${closedTcpPort()}", 500L)
        try {
            assertThrows<IOException> { client.submitScore(delivery) }
        } finally {
            client.close()
        }
    }

    @Test
    fun `a rejection leaves the delivery pending`() {
        withServer(status = 500) { _, client -> assertFalse(client.submitScore(delivery)) }
    }

    @Test
    fun `the score is posted to the board's scores collection`() {
        val player = delivery.playerId.toString()
        withServer(status = 200) { received, client ->
            assertTrue(client.submitScore(delivery))

            val request = received.poll(5, TimeUnit.SECONDS)
            assertNotNull(request, "no request reached the server")
            assertEquals("POST", request!!.method)
            assertEquals("/v1/leaderboards/bedwars.solos/scores", request.path)

            val body = ObjectMapper().readTree(request.body)
            assertEquals(player, body["playerId"].asText())
            assertEquals(1400L, body["score"].asLong())
            // The rating is the player's standing, not a running total: a resubmitted result
            // must land on the same number rather than adding to it.
            assertEquals("REPLACE", body["mode"].asText())
            assertEquals(
                "${delivery.matchId}:$player:bedwars.solos",
                body["idempotencyKey"].asText(),
            )
            assertEquals(7, body["revision"].asLong())
        }
    }

    @Test
    fun `a committed status releases a partially written response body`() {
        val headers = CountDownLatch(1)
        val release = CountDownLatch(1)
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { exchange ->
            exchange.use {
                it.requestBody.readAllBytes()
                it.sendResponseHeaders(200, 4096)
                it.responseBody.write(1)
                it.responseBody.flush()
                headers.countDown()
                release.await(8, TimeUnit.SECONDS)
            }
        }
        server.start()
        val client = LeaderboardClient("127.0.0.1:${server.address.port}", 2000L)
        Executors.newSingleThreadExecutor().use { worker ->
            try {
                val submitted = worker.submit<Boolean> { client.submitScore(delivery) }
                assertTrue(headers.await(3, TimeUnit.SECONDS))
                assertTrue(submitted.get(3, TimeUnit.SECONDS))
            } finally {
                release.countDown()
                server.stop(0)
                client.close()
            }
        }
    }

    private fun withServer(
        status: Int,
        block: (ArrayBlockingQueue<RecordedRequest>, LeaderboardClient) -> Unit,
    ) {
        val received = ArrayBlockingQueue<RecordedRequest>(4)
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { exchange ->
            received.offer(
                RecordedRequest(
                    method = exchange.requestMethod,
                    path = exchange.requestURI.path,
                    body = exchange.requestBody.readBytes().decodeToString(),
                )
            )
            exchange.sendResponseHeaders(status, -1)
            exchange.close()
        }
        server.start()
        val client = LeaderboardClient("127.0.0.1:${server.address.port}", 2000L)
        try {
            block(received, client)
        } finally {
            client.close()
            server.stop(0)
        }
    }

    /** A port nothing is listening on, so the connection is refused immediately. */
    private fun closedTcpPort(): Int = ServerSocket(0).use { it.localPort }
}

private data class RecordedRequest(val method: String, val path: String, val body: String)
