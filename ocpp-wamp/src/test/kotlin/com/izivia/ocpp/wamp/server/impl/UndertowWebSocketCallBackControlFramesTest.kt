package com.izivia.ocpp.wamp.server.impl

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.izivia.ocpp.OcppVersion.OCPP_1_6
import com.izivia.ocpp.wamp.getFreePort
import com.izivia.ocpp.wamp.runWithTimeout
import org.http4k.core.PolyHandler
import org.http4k.server.Http4kServer
import org.http4k.server.asServer
import org.http4k.websocket.Websocket
import org.http4k.websocket.WsResponse
import org.http4k.websocket.WsStatus
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import strikt.api.expectThat
import strikt.api.expectThrows
import strikt.assertions.contains
import strikt.assertions.isEqualTo
import strikt.assertions.isFalse
import strikt.assertions.isGreaterThanOrEqualTo
import strikt.assertions.isNotNull
import strikt.assertions.isTrue
import strikt.assertions.single
import java.net.URI
import java.net.http.HttpClient
import java.net.http.WebSocket
import java.nio.ByteBuffer
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/**
 * The transport hooks the server-initiated Ping relies on, against a real Undertow socket on the subprotocol path.
 */
class UndertowWebSocketCallBackControlFramesTest {
    private val port = getFreePort()
    private val httpClient = HttpClient.newHttpClient()
    private val sockets = CompletableFuture<ControlFrameAwareWebsocket>()
    private val inboundFrames = AtomicInteger()
    private val pongs = AtomicInteger()
    private val closed = CountDownLatch(1)
    private val stations = CopyOnWriteArrayList<TestStation>()
    private lateinit var server: Http4kServer

    @Volatile
    private var failMessages = false

    @BeforeEach
    fun startServer() {
        server = PolyHandler(ws = {
            WsResponse { ws ->
                val socket = ws as ControlFrameAwareWebsocket
                socket.onInboundFrame { inboundFrames.incrementAndGet() }
                socket.onPong { pongs.incrementAndGet() }
                ws.onMessage { if (failMessages) throw IllegalStateException("failing handler") }
                ws.onClose { closed.countDown() }
                sockets.complete(socket)
            }
        }).asServer(Undertow(port, enableHttp2 = false, wsSubprotocols = setOf(OCPP_1_6.subprotocol))).start()
    }

    @AfterEach
    fun stopServer() {
        // HttpClient.close() waits for every open WebSocket, a peer that never answers a close included
        stations.forEach { it.ws.abort() }
        httpClient.close()
        server.stop()
    }

    @Test
    fun `should send a ping the peer answers with a pong`() {
        val station = connect()

        socket().sendPing()

        runWithTimeout {
            expectThat(station.receivedPings.get()).isEqualTo(1)
            expectThat(pongs.get()).isEqualTo(1)
            expectThat(inboundFrames.get()).isEqualTo(1)
        }
    }

    @Test
    fun `should notify an inbound frame for every text, binary, ping and pong frame`() {
        val station = connect()
        socket()

        station.ws.sendText("text", true).get(5, TimeUnit.SECONDS)
        station.ws.sendBinary(ByteBuffer.wrap("binary".toByteArray()), true).get(5, TimeUnit.SECONDS)
        station.ws.sendPing(ByteBuffer.allocate(0)).get(5, TimeUnit.SECONDS)
        station.ws.sendPong(ByteBuffer.allocate(0)).get(5, TimeUnit.SECONDS)

        runWithTimeout { expectThat(inboundFrames.get()).isEqualTo(4) }
    }

    @Test
    fun `should notify an inbound text frame even when the message handler fails`() {
        val station = connect()
        socket()
        failMessages = true

        station.ws.sendText("text", true).get(5, TimeUnit.SECONDS)

        runWithTimeout { expectThat(inboundFrames.get()).isGreaterThanOrEqualTo(1) }
    }

    @Test
    fun `should run a scheduled task on the I O thread after its delay`() {
        connect()
        val ranOn = CompletableFuture<String>()
        val scheduledAt = System.nanoTime()

        socket().schedule(100) { ranOn.complete(Thread.currentThread().name) }

        val threadName = ranOn.get(5, TimeUnit.SECONDS)
        expectThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - scheduledAt)).isGreaterThanOrEqualTo(100)
        expectThat(threadName.contains("I/O")).isTrue()
    }

    @Test
    fun `should not run a cancelled task`() {
        connect()
        val ran = AtomicBoolean()

        socket().schedule(200) { ran.set(true) }.cancel()

        Thread.sleep(500)
        expectThat(ran.get()).isFalse()
    }

    @Test
    fun `should close the channel without waiting for a silent peer`() {
        val station = connect(answersClose = false)

        socket().closeWithoutWaiting(WsStatus(1001, "ping timeout"))

        expectThat(closed.await(5, TimeUnit.SECONDS)).isTrue()
        runWithTimeout { expectThat(station.closeCode.get()).isNotNull().isEqualTo(1001) }
    }

    @Test
    fun `should log a ping the closing channel refuses and close the channel`() {
        val station = connect(answersClose = false)
        (socket() as Websocket).close(WsStatus(1000, "bye"))
        runWithTimeout { expectThat(station.closeCode.get()).isEqualTo(1000) }
        expectThat(closed.count).isEqualTo(1)

        val logger = LoggerFactory.getLogger(UndertowWebSocketCallBack::class.java) as Logger
        val appender = ListAppender<ILoggingEvent>().apply { start() }
        logger.addAppender(appender)
        try {
            socket().sendPing()
        } finally {
            logger.detachAppender(appender)
        }

        expectThat(closed.await(5, TimeUnit.SECONDS)).isTrue()
        expectThat(appender.list.filter { "ping not sent" in it.formattedMessage }).single().and {
            get { level }.isEqualTo(Level.WARN)
            get { formattedMessage }.contains("/ws/CS1").contains("IOException")
        }
    }

    @Test
    fun `should cancel the backstop of a close once its flush ends`() {
        val close = FlushedClose()

        closeOnceFlushed(close::schedule, close::closeChannel) { flushEnded -> close.flushEnded = flushEnded }
        expectThat(close.backstopDelay).isEqualTo(CLOSE_FLUSH_TIMEOUT_MILLIS)
        expectThat(close.channelClosed).isFalse()
        close.flushEnded()

        expectThat(close.channelClosed).isTrue()
        expectThat(close.backstopCancelled).isTrue()
    }

    @Test
    fun `should cancel the backstop of a close whose flush ends before the send returns`() {
        val close = FlushedClose()

        closeOnceFlushed(close::schedule, close::closeChannel) { flushEnded -> flushEnded() }

        expectThat(close.channelClosed).isTrue()
        expectThat(close.backstopCancelled).isTrue()
    }

    @Test
    fun `should close the channel by the backstop when the close cannot be sent`() {
        val close = FlushedClose()

        expectThrows<IllegalStateException> {
            closeOnceFlushed(close::schedule, close::closeChannel) { throw IllegalStateException("cannot send") }
        }
        expectThat(close.backstopCancelled).isFalse()
        close.runBackstop()

        expectThat(close.channelClosed).isTrue()
    }

    /** The timer and the channel of a close, its flush ending when the test says so. */
    private class FlushedClose {
        var backstopDelay: Long? = null
        var backstopCancelled = false
        var channelClosed = false
        var flushEnded: () -> Unit = {}
        lateinit var runBackstop: () -> Unit

        fun schedule(delayMillis: Long, task: () -> Unit): ScheduledTask {
            backstopDelay = delayMillis
            runBackstop = task
            return ScheduledTask { backstopCancelled = true }
        }

        fun closeChannel() {
            channelClosed = true
        }
    }

    private fun socket() = sockets.get(5, TimeUnit.SECONDS)

    private fun connect(answersClose: Boolean = true): TestStation {
        val receivedPings = AtomicInteger()
        val closeCode = AtomicReference<Int?>()
        val ws = httpClient.newWebSocketBuilder()
            .subprotocols(OCPP_1_6.subprotocol)
            .buildAsync(
                URI("ws://localhost:$port/ws/CS1"),
                object : WebSocket.Listener {
                    override fun onPing(webSocket: WebSocket, message: ByteBuffer): CompletionStage<*>? {
                        receivedPings.incrementAndGet()
                        return super.onPing(webSocket, message)
                    }

                    override fun onClose(webSocket: WebSocket, statusCode: Int, reason: String): CompletionStage<*>? {
                        closeCode.set(statusCode)
                        // a stage that never completes keeps the client from answering the close frame
                        return if (answersClose) null else CompletableFuture<Unit>()
                    }
                }
            )
            .get(5, TimeUnit.SECONDS)
        return TestStation(ws, receivedPings, closeCode).also(stations::add)
    }

    private class TestStation(
        val ws: WebSocket,
        val receivedPings: AtomicInteger,
        val closeCode: AtomicReference<Int?>
    )
}
