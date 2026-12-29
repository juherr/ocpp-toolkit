package com.izivia.ocpp.wamp.server.impl

import com.izivia.ocpp.CSOcppId
import com.izivia.ocpp.OcppVersion.OCPP_1_6
import com.izivia.ocpp.utils.MessageErrorCode
import com.izivia.ocpp.utils.OcppErrorCategory
import com.izivia.ocpp.utils.OcppErrorEvent
import com.izivia.ocpp.utils.OcppErrorListener
import com.izivia.ocpp.wamp.getFreePort
import com.izivia.ocpp.wamp.messages.WampMessage
import com.izivia.ocpp.wamp.messages.WampMessageMeta
import com.izivia.ocpp.wamp.messages.WampMessageType
import com.izivia.ocpp.wamp.server.OcppWampServer
import com.izivia.ocpp.wamp.server.OcppWampServerHandler
import com.izivia.ocpp.wamp.server.asServer
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.http4k.core.Method
import org.http4k.server.Http4kServer
import org.http4k.websocket.PushPullAdaptingWebSocket
import org.http4k.websocket.WsMessage
import org.http4k.websocket.WsStatus
import org.junit.jupiter.api.Test
import strikt.api.expectThat
import strikt.api.expectThrows
import strikt.assertions.all
import strikt.assertions.contains
import strikt.assertions.containsExactlyInAnyOrder
import strikt.assertions.isA
import strikt.assertions.isEqualTo
import strikt.assertions.isFalse
import strikt.assertions.isLessThan
import strikt.assertions.isLessThanOrEqualTo
import strikt.assertions.isNotNull
import strikt.assertions.isNull
import strikt.assertions.isTrue
import strikt.assertions.single
import strikt.assertions.startsWith
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executor
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlin.time.measureTime
import org.http4k.core.Request as Http4kRequest

class OcppWampServerCallsExecutorTest {

    @Test
    fun `should bound the default executor by the number of processors and a queue of 1024 calls`() {
        val settings = OcppWampServerSettings()

        expectThat(settings) {
            get { timeoutInMs }.isEqualTo(30_000)
            get { maxConcurrentCalls }.isEqualTo(32 * Runtime.getRuntime().availableProcessors())
            get { maxQueuedCalls }.isEqualTo(1024)
            get { maxCallsPerStation }.isEqualTo(4)
        }
        val executor = settings.buildCallsExecutor()
        try {
            expectThat(executor).isA<ToolkitOwnedExecutor>().and {
                get { corePoolSize }.isEqualTo(settings.maxConcurrentCalls)
                get { maximumPoolSize }.isEqualTo(settings.maxConcurrentCalls)
                get { queue.remainingCapacity() }.isEqualTo(1024)
                get { rejectedExecutionHandler }.isA<ThreadPoolExecutor.AbortPolicy>()
            }
        } finally {
            (executor as ExecutorService).shutdownNow()
        }
    }

    @Test
    fun `should refuse call bounds that cannot run a call`() {
        expectThrows<IllegalArgumentException> { OcppWampServerSettings(maxConcurrentCalls = 0) }
            .get { message }.isNotNull().contains("maxConcurrentCalls").contains("0")
        expectThrows<IllegalArgumentException> { OcppWampServerSettings(maxConcurrentCalls = -3) }
            .get { message }.isNotNull().contains("maxConcurrentCalls").contains("-3")
        expectThrows<IllegalArgumentException> { OcppWampServerSettings(maxQueuedCalls = -1) }
            .get { message }.isNotNull().contains("maxQueuedCalls").contains("-1")
        expectThat(OcppWampServerSettings(200, maxQueuedCalls = 0).maxQueuedCalls).isEqualTo(0)
        expectThrows<IllegalArgumentException> { OcppWampServerSettings(maxCallsPerStation = 0) }
            .get { message }.isNotNull().contains("maxCallsPerStation").contains("0")
        expectThrows<IllegalArgumentException> { OcppWampServerSettings(maxCallsPerStation = -2) }
            .get { message }.isNotNull().contains("maxCallsPerStation").contains("-2")
    }

    @Test
    fun `should answer a call over the bounds once with an InternalError and report it once`() {
        withServer(OcppWampServerSettings(timeoutInMs = 10_000, maxConcurrentCalls = 2, maxQueuedCalls = 1)) {
            val station = connect("CS1")
            station.send(blocked("block-1"), blocked("block-2"))
            awaitStarted(2)
            station.send(blocked("block-3"))
            station.send(call("over-1"))

            expectThat(station.next()).isEqualTo("""[4,"over-1","InternalError","Internal error",{}]""")
            release()
            expectThat((1..3).map { station.next().resultId() })
                .containsExactlyInAnyOrder("block-1", "block-2", "block-3")
            expectThat(station.noMoreFrames()).isTrue()
            expectThat(runs).isEqualTo(mapOf("block-1" to 1, "block-2" to 1, "block-3" to 1))
            expectThat(events).single().and {
                get { category }.isEqualTo(OcppErrorCategory.TRANSPORT_ERROR)
                get { errorCode }.isEqualTo(MessageErrorCode.INTERNAL_ERROR)
                get { messageId }.isEqualTo("over-1")
            }
            // the rejected call is no longer counted in flight: shutdown does not wait for it
            expectThat(measureTime { wampServer.shutdown() }).isLessThan(5.seconds)
        }
    }

    @Test
    fun `should run calls on at most maxConcurrentCalls named daemon threads`() {
        withServer(OcppWampServerSettings(maxConcurrentCalls = 2, maxQueuedCalls = 2)) {
            val station = connect("CS1")
            station.send(blocked("block-1"), blocked("block-2"), blocked("block-3"), blocked("block-4"))
            awaitStarted(2)
            release()

            expectThat((1..4).map { station.next().resultId() })
                .containsExactlyInAnyOrder("block-1", "block-2", "block-3", "block-4")
            expectThat(threads.toSet()) {
                get { size }.isLessThanOrEqualTo(2)
                all {
                    get { name }.startsWith("ocpp-wamp-call-")
                    get { isDaemon }.isTrue()
                }
            }
        }
    }

    @Test
    fun `should reject a call when every thread is busy and nothing may be queued`() {
        withServer(OcppWampServerSettings(maxConcurrentCalls = 2, maxQueuedCalls = 0)) {
            val station = connect("CS1")
            station.send(blocked("block-1"), blocked("block-2"))
            awaitStarted(2)
            station.send(call("over-1"))

            expectThat(station.next()).isEqualTo("""[4,"over-1","InternalError","Internal error",{}]""")
            release()
            expectThat((1..2).map { station.next().resultId() }).containsExactlyInAnyOrder("block-1", "block-2")
            expectThat(events).single().get { messageId }.isEqualTo("over-1")
        }
    }

    @Test
    fun `should serve another station while capacity remains`() {
        withServer(OcppWampServerSettings(maxConcurrentCalls = 3, maxQueuedCalls = 0)) {
            val busy = connect("CS1")
            val other = connect("CS2")
            busy.send(blocked("block-1"), blocked("block-2"))
            awaitStarted(2)

            other.send(call("other-1"))

            expectThat(other.next().resultId()).isEqualTo("other-1")
            release()
            expectThat((1..2).map { busy.next().resultId() }).containsExactlyInAnyOrder("block-1", "block-2")
            expectThat(events.toList()).isEqualTo(emptyList())
        }
    }

    @Test
    fun `should reject a station's call beyond its bound while another station is still served`() {
        withServer(OcppWampServerSettings(maxConcurrentCalls = 3, maxQueuedCalls = 0, maxCallsPerStation = 2)) {
            val busy = connect("CS1")
            val other = connect("CS2")
            busy.send(blocked("block-1"), blocked("block-2"))
            awaitStarted(2)

            // without the bound per station, this call would take the last thread
            busy.send(blocked("over-1"))
            expectThat(busy.next()).isEqualTo("""[4,"over-1","InternalError","Internal error",{}]""")
            other.send(call("other-1"))

            expectThat(other.next().resultId()).isEqualTo("other-1")
            release()
            expectThat((1..2).map { busy.next().resultId() }).containsExactlyInAnyOrder("block-1", "block-2")
            expectThat(busy.noMoreFrames()).isTrue()
            expectThat(runs["over-1"]).isNull()
            expectThat(events).single().and {
                get { category }.isEqualTo(OcppErrorCategory.TRANSPORT_ERROR)
                get { errorCode }.isEqualTo(MessageErrorCode.INTERNAL_ERROR)
                get { ocppId }.isEqualTo("CS1")
                get { messageId }.isEqualTo("over-1")
                // a rejection too, but told apart from the saturation of the executor
                get { cause }.isA<StationCallLimitExceededException>().isA<RejectedExecutionException>()
            }
            awaitNoCallInFlight()
        }
    }

    @Test
    fun `should count the calls of a station over its successive connections`() {
        withServer(OcppWampServerSettings(maxConcurrentCalls = 3, maxQueuedCalls = 0, maxCallsPerStation = 2)) {
            val first = connect("CS1")
            first.send(blocked("block-1"), blocked("block-2"))
            awaitStarted(2)

            // the replacement connection does not reset the count while the calls of the first one still run
            val second = connect("CS1")
            second.send(call("again-1"))
            expectThat(second.next()).isEqualTo("""[4,"again-1","InternalError","Internal error",{}]""")

            release()
            // the calls of the closed connection still free their slots once they end
            awaitNoCallInFlight()
            second.send(call("again-2"))
            expectThat(second.next().resultId()).isEqualTo("again-2")
            expectThat(events.map { it.messageId }).isEqualTo(listOf("again-1"))
        }
    }

    @Test
    fun `should count the calls of a station over its connections whatever the case of its id`() {
        withServer(OcppWampServerSettings(maxConcurrentCalls = 3, maxQueuedCalls = 0, maxCallsPerStation = 2)) {
            val first = connect("CP1")
            first.send(blocked("block-1"), blocked("block-2"))
            awaitStarted(2)

            // the server registers the connections of a station case-insensitively: so does the bound
            val second = connect("cp1")
            second.send(call("again-1"))
            expectThat(second.next()).isEqualTo("""[4,"again-1","InternalError","Internal error",{}]""")

            release()
            awaitNoCallInFlight()
            expectThat(events.map { it.messageId }).isEqualTo(listOf("again-1"))
        }
    }

    @Test
    fun `should free the slot of a station once its call is answered`() {
        withServer(OcppWampServerSettings(maxCallsPerStation = 1)) {
            val station = connect("CS1")
            station.send(call("call-1"))
            expectThat(station.next().resultId()).isEqualTo("call-1")

            // at once: the slot is freed before the answer is sent
            station.send(call("call-2"))
            expectThat(station.next().resultId()).isEqualTo("call-2")
            expectThat(events.toList()).isEqualTo(emptyList())
        }
    }

    @Test
    fun `should free the slot of a station once its handler failed`() {
        withServer(OcppWampServerSettings(maxCallsPerStation = 1)) {
            val station = connect("CS1")
            station.send(failing("fail-1"))
            expectThat(station.next()).isEqualTo("""[4,"fail-1","InternalError","Internal error",{}]""")

            station.send(call("call-1"))
            expectThat(station.next().resultId()).isEqualTo("call-1")
            expectThat(events).single().get { category }.isEqualTo(OcppErrorCategory.HANDLER_ERROR)
        }
    }

    @Test
    fun `should free the slot of a station once the executor rejected its call`() {
        withServer(OcppWampServerSettings(maxConcurrentCalls = 1, maxQueuedCalls = 0, maxCallsPerStation = 1)) {
            val station = connect("CS1")
            val other = connect("CS2")
            other.send(blocked("block-1"))
            awaitStarted(1)

            station.send(call("rejected-1"))
            expectThat(station.next()).isEqualTo("""[4,"rejected-1","InternalError","Internal error",{}]""")
            expectThat((wampServer as UndertowOcppWampServer).callsInFlightPerStation()).isEqualTo(mapOf("cs2" to 1))

            release()
            expectThat(other.next().resultId()).isEqualTo("block-1")
            awaitNoCallInFlight()
            station.send(call("call-1"))
            expectThat(station.next().resultId()).isEqualTo("call-1")
            // the saturation of the executor, not the bound of the station
            expectThat(events).single().get { cause }
                .isA<RejectedExecutionException>().not().isA<StationCallLimitExceededException>()
        }
    }

    @Test
    fun `should accept with a bound of one a call sent on receipt of the previous answer`() {
        expectSlotFreedOnceByTheAnswer(PumpedStation())
    }

    @Test
    fun `should free the slot of a call once when its handler fails`() {
        expectSlotFreedOnceByTheAnswer(PumpedStation(onFirstCall = { throw IllegalStateException("on purpose") }))
    }

    @Test
    fun `should free the slot of a call once when its answer cannot be sent`() {
        expectSlotFreedOnceByTheAnswer(PumpedStation(firstSendFailure = IllegalStateException("cannot send")))
    }

    @Test
    fun `should free the slot of a call once when the CALLERROR of its failed handler cannot be sent`() {
        expectSlotFreedOnceByTheAnswer(
            PumpedStation(
                onFirstCall = { throw IllegalStateException("on purpose") },
                firstSendFailure = IllegalStateException("cannot send")
            )
        )
    }

    @Test
    fun `should free the slot of a call once when the executor rejects it`() {
        expectSlotFreedOnceByTheAnswer(PumpedStation(rejectFirstCall = true))
    }

    @Test
    fun `should free the slot of a call once when it is not answered`() {
        // a virtual machine error is neither answered nor swallowed
        val station = PumpedStation(onFirstCall = { throw OutOfMemoryError("on purpose") })
        station.receive("call-1")
        expectThrows<OutOfMemoryError> { station.runNextCall() }
        expectThat(station.sent.toList()).isEqualTo(emptyList())

        station.receive("call-2")

        station.expectOnlySlotTakenBy("call-2")
    }

    @Test
    fun `should count a call in flight for the shutdown until its answer is sent`() {
        val station = PumpedStation()
        val duringSend = mutableListOf<Pair<Int, Map<String, Int>>>()
        station.onFirstSend = { duringSend.add(station.app.callsInFlight() to station.app.callsInFlightPerStation()) }
        station.receive("call-1")

        station.runNextCall()

        expectThat(duringSend).single().isEqualTo(1 to emptyMap())
        expectThat(station.app.callsInFlight()).isEqualTo(0)
    }

    /**
     * Expects the slot of `call-1` to be free as its answer is sent, for the `call-2` the station sends on receiving
     * it, and not to be freed again once `call-1` ends, which would let a second call run beside `call-2`.
     */
    private fun expectSlotFreedOnceByTheAnswer(station: PumpedStation) {
        station.onFirstSend = { station.receive("call-2") }

        station.receive("call-1")
        // the answer of a rejected call is sent on its submission; a send that fails is rethrown to the executor
        if (station.pending.isNotEmpty() && station.sent.isEmpty()) runCatching { station.runNextCall() }

        expectThat(station.sent.map { WampMessage.parse(it)?.msgId }).isEqualTo(listOf("call-1"))
        station.expectOnlySlotTakenBy("call-2")
    }

    /**
     * A station with a bound of one, on a fake socket and an executor that keeps the calls until [runNextCall]: all on
     * the test thread, so that a call can be received at the very moment an answer is sent.
     */
    private class PumpedStation(
        private val onFirstCall: () -> Unit = {},
        private val firstSendFailure: Exception? = null,
        private val rejectFirstCall: Boolean = false
    ) {
        val pending = ArrayDeque<Runnable>()
        val sent = mutableListOf<String>()
        var onFirstSend: () -> Unit = {}
        private var submitted = 0
        private val events = mutableListOf<OcppErrorEvent>()

        private val socket = object : PushPullAdaptingWebSocket() {
            override fun send(message: WsMessage) {
                sent.add(message.bodyString())
                if (sent.size == 1) {
                    onFirstSend()
                    firstSendFailure?.let { throw it }
                }
            }

            override fun close(status: WsStatus) = Unit
        }

        val app = OcppWampServerApp(
            ocppVersions = setOf(OCPP_1_6),
            handlers = {
                listOf(object : OcppWampServerHandler {
                    override fun accept(ocppId: CSOcppId) = true
                    override fun onAction(meta: WampMessageMeta, msg: WampMessage): WampMessage {
                        if (msg.msgId == "call-1") onFirstCall()
                        return WampMessage.CallResult(msg.msgId, "{}")
                    }
                })
            },
            ocppWsEndpoint = OcppWsEndpoint("ws"),
            settings = object : OcppWampServerSettings(maxCallsPerStation = 1) {
                override fun buildCallsExecutor() = Executor {
                    if (submitted++ == 0 && rejectFirstCall) throw RejectedExecutionException("saturated")
                    pending.add(it)
                }
            },
            errorListener = OcppErrorListener { events.add(it) }
        )

        init {
            app.newRoutingHandler()(
                Http4kRequest(Method.GET, "/ws/CS1").header("Sec-WebSocket-Protocol", "ocpp1.6")
            ).consumer(socket)
        }

        fun receive(id: String) = socket.triggerMessage(WsMessage("""[2,"$id","Heartbeat",{}]"""))

        fun runNextCall() = pending.removeFirst().run()

        /** Expects [id] to hold the only slot: a further call is refused until it is answered, and accepted then. */
        fun expectOnlySlotTakenBy(id: String) {
            expectThat(app.callsInFlightPerStation()).isEqualTo(mapOf("cs1" to 1))
            receive("over-1")
            expectThat(sent.last()).isEqualTo("""[4,"over-1","InternalError","Internal error",{}]""")
            expectThat(events.last().cause).isA<StationCallLimitExceededException>()

            expectThat(pending.size).isEqualTo(1)
            runNextCall()
            expectThat(sent.last()).isEqualTo("""[3,"$id",{}]""")
            expectThat(app.callsInFlightPerStation()).isEqualTo(emptyMap())
            expectThat(app.callsInFlight()).isEqualTo(0)
        }
    }

    @Test
    fun `should free the slots of the calls dropped when the shutdown drain times out`() {
        withServer(OcppWampServerSettings(timeoutInMs = 300, maxConcurrentCalls = 1, maxQueuedCalls = 1)) {
            val station = connect("CS1")
            // never released before the end of the test: only an interruption ends it
            station.send(blocked("block-1"))
            awaitStarted(1)
            station.send(call("queued-1"))
            awaitQueued(1)

            wampServer.shutdown()

            expectThat(runs["queued-1"]).isNull()
            awaitNoCallInFlight()
        }
    }

    @Test
    fun `should bound the calls of a station on an executor of the caller`() {
        val own = Executors.newFixedThreadPool(4)
        try {
            val settings = object : OcppWampServerSettings(maxCallsPerStation = 1) {
                override fun buildCallsExecutor(): Executor = own
            }
            withServer(settings) {
                val busy = connect("CS1")
                val other = connect("CS2")
                busy.send(blocked("block-1"))
                awaitStarted(1)

                busy.send(call("over-1"))
                expectThat(busy.next()).isEqualTo("""[4,"over-1","InternalError","Internal error",{}]""")
                other.send(call("other-1"))
                expectThat(other.next().resultId()).isEqualTo("other-1")

                release()
                expectThat(busy.next().resultId()).isEqualTo("block-1")
                expectThat(events).single().get { messageId }.isEqualTo("over-1")
                awaitNoCallInFlight()
            }
        } finally {
            own.shutdownNow()
        }
    }

    @Test
    fun `should wait for the calls in flight then stop the threads of its own executor on shutdown`() {
        withServer(OcppWampServerSettings(timeoutInMs = 10_000, maxConcurrentCalls = 2, maxQueuedCalls = 1)) {
            val station = connect("CS1")
            station.send(blocked("block-1"), blocked("block-2"), blocked("block-3"))
            awaitStarted(2)
            // block-3 must be in flight before the shutdown starts: read after it, it would be rejected
            awaitQueued(1)

            val shutdownDone = CountDownLatch(1)
            val shutdownThread = thread(name = "test-shutdown") {
                wampServer.shutdown()
                shutdownDone.countDown()
            }
            station.awaitShuttingDown()
            expectThat(shutdownDone.count).isEqualTo(1)
            release()

            expectThat((1..3).map { station.next().resultId() })
                .containsExactlyInAnyOrder("block-1", "block-2", "block-3")
            expectThat(shutdownDone.await(10, TimeUnit.SECONDS)).isTrue()
            shutdownThread.join(5_000)
            // awaitTermination returns slightly before a worker thread dies
            threads.toSet().forEach { it.join(5_000) }
            expectThat(threads.toSet()).all { get { isAlive }.isFalse() }
            expectThat((builtExecutor.get() as ExecutorService).isTerminated).isTrue()

            // a second shutdown is harmless
            expectThat(measureTime { wampServer.shutdown() }).isLessThan(5.seconds)
        }
    }

    @Test
    fun `should drop the queued calls and interrupt the running ones when the shutdown drain times out`() {
        val timeoutInMs = 300L
        withServer(OcppWampServerSettings(timeoutInMs = timeoutInMs, maxConcurrentCalls = 2, maxQueuedCalls = 1)) {
            val station = connect("CS1")
            // never released before the end of the test: only an interruption ends it
            station.send(blocked("block-1"))
            // ends once the connection is closed, freeing a thread that a queued call left there would then take
            station.send(blockedUntilClosed("closed-1"))
            awaitStarted(2)
            station.send(call("queued-1"))
            awaitQueued(1)

            val start = TimeSource.Monotonic.markNow()
            wampServer.shutdown()
            expectThat(start.elapsedNow()).isLessThan(timeoutInMs.milliseconds + 3.seconds)

            expectThat(station.closed.count).describedAs("connection closed").isEqualTo(0)
            expectThat(threads.toSet()) {
                get { size }.isEqualTo(2)
                all { get { join(3_000); isAlive }.isFalse() }
            }
            expectThat(runs["queued-1"]).isNull()
            // the dropped call is no longer counted in flight: a second shutdown does not wait for it
            expectThat(measureTime { wampServer.shutdown() }).isLessThan(timeoutInMs.milliseconds)
        }
    }

    @Test
    fun `should shut down the default executor returned by an override`() {
        val settings = object : OcppWampServerSettings(maxConcurrentCalls = 2) {
            override fun buildCallsExecutor() = super.buildCallsExecutor()
        }
        withServer(settings) {
            val station = connect("CS1")
            station.send(call("call-1"))
            expectThat(station.next().resultId()).isEqualTo("call-1")

            wampServer.shutdown()

            expectThat((builtExecutor.get() as ExecutorService).isShutdown).isTrue()
        }
    }

    @Test
    fun `should leave the executor of the caller running on shutdown`() {
        val own = Executors.newFixedThreadPool(2)
        try {
            val settings = object : OcppWampServerSettings(maxConcurrentCalls = 1, maxQueuedCalls = 0) {
                override fun buildCallsExecutor(): Executor = own
            }
            withServer(settings) {
                val station = connect("CS1")
                station.send(call("call-1"))
                expectThat(station.next().resultId()).isEqualTo("call-1")

                wampServer.shutdown()

                expectThat(own.isShutdown).isFalse()
                expectThat(own.submit<String> { "still running" }.get(5, TimeUnit.SECONDS)).isEqualTo("still running")
            }
        } finally {
            own.shutdownNow()
        }
    }

    private fun call(id: String) = """[2,"$id","Heartbeat",{}]"""

    private fun blocked(id: String) = """[2,"$id","Heartbeat",{"block":true}]"""

    private fun failing(id: String) = """[2,"$id","Heartbeat",{"fail":true}]"""

    private fun blockedUntilClosed(id: String) = """[2,"$id","Heartbeat",{"untilClosed":true}]"""

    private fun String.resultId(): String =
        WampMessage.parse(this).let {
            expectThat(it).isNotNull().get { msgType }.isEqualTo(WampMessageType.CALL_RESULT)
            it!!.msgId
        }

    /** A real server whose handler answers every call, after waiting for [release] when the call asks to block. */
    private class Harness(
        val wampServer: OcppWampServer,
        val server: Http4kServer,
        val port: Int,
        val events: List<OcppErrorEvent>,
        val builtExecutor: AtomicReference<Executor>
    ) {
        val threads = CopyOnWriteArrayList<Thread>()
        private val counts = ConcurrentHashMap<String, AtomicInteger>()
        private val started = LinkedBlockingQueue<String>()
        private val released = CountDownLatch(1)
        private val connectionClosed = CountDownLatch(1)
        private val http = OkHttpClient()
        private val clients = CopyOnWriteArrayList<WebSocket>()

        val runs: Map<String, Int> get() = counts.mapValues { it.value.get() }

        fun onAction(msg: WampMessage): WampMessage {
            threads.add(Thread.currentThread())
            counts.computeIfAbsent(msg.msgId) { AtomicInteger() }.incrementAndGet()
            if (msg.payload.contains("fail")) {
                throw IllegalStateException("failing on purpose")
            } else if (msg.payload.contains("untilClosed")) {
                started.add(msg.msgId)
                check(connectionClosed.await(10, TimeUnit.SECONDS)) { "no connection closed for ${msg.msgId}" }
            } else if (msg.payload.contains("block")) {
                started.add(msg.msgId)
                check(released.await(10, TimeUnit.SECONDS)) { "the test never released ${msg.msgId}" }
            }
            return WampMessage.CallResult(msg.msgId, "{}")
        }

        fun awaitStarted(count: Int) = repeat(count) {
            started.poll(5, TimeUnit.SECONDS) ?: throw AssertionError("no blocked call started within 5 s")
        }

        fun release() = released.countDown()

        // no hook tells when the executor queued a call: poll its queue, within a bound that fails loudly
        fun awaitQueued(count: Int) {
            val queue = (builtExecutor.get() as ThreadPoolExecutor).queue
            val start = TimeSource.Monotonic.markNow()
            while (queue.size < count) {
                if (start.elapsedNow() > 5.seconds) throw AssertionError("$count calls not queued within 5 s")
                Thread.sleep(5)
            }
        }

        // a call of a closed connection, or dropped, ends without a frame to wait for: poll the count, within a bound
        // that fails loudly
        fun awaitNoCallInFlight() {
            val app = wampServer as UndertowOcppWampServer
            val start = TimeSource.Monotonic.markNow()
            while (app.callsInFlightPerStation().isNotEmpty()) {
                if (start.elapsedNow() > 5.seconds) {
                    throw AssertionError("calls still in flight: ${app.callsInFlightPerStation()}")
                }
                Thread.sleep(5)
            }
        }

        fun connect(ocppId: String): Station {
            val frames = LinkedBlockingQueue<String>()
            val connected = CountDownLatch(1)
            val client = http.newWebSocket(
                Request.Builder().url("ws://localhost:$port/ws/$ocppId").header("Sec-WebSocket-Protocol", "ocpp1.6")
                    .build(),
                object : WebSocketListener() {
                    override fun onOpen(webSocket: WebSocket, response: Response) = connected.countDown()
                    override fun onMessage(webSocket: WebSocket, text: String) {
                        frames.add(text)
                    }

                    override fun onClosing(webSocket: WebSocket, code: Int, reason: String) =
                        connectionClosed.countDown()

                    override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) =
                        connectionClosed.countDown()
                }
            )
            clients.add(client)
            expectThat(connected.await(5, TimeUnit.SECONDS)).describedAs("$ocppId connected").isTrue()
            return Station(client, frames, connectionClosed)
        }

        fun close() {
            release()
            clients.forEach { it.close(1000, null) }
            http.dispatcher.executorService.shutdown()
            server.stop()
            wampServer.shutdown()
        }
    }

    private class Station(
        private val client: WebSocket,
        private val frames: LinkedBlockingQueue<String>,
        val closed: CountDownLatch
    ) {
        fun send(vararg messages: String) = messages.forEach { client.send(it) }

        fun next(): String = frames.poll(5, TimeUnit.SECONDS) ?: throw AssertionError("no frame within 5 s")

        // long enough for a duplicate answer to show up
        fun noMoreFrames(): Boolean = frames.poll(300, TimeUnit.MILLISECONDS) == null

        /**
         * Sends probes until the server rejects one because it is shutting down. A probe sent before is answered at
         * once too: by its handler, or by a rejection of the saturated executor.
         */
        fun awaitShuttingDown() {
            repeat(500) { attempt ->
                send("""[2,"probe-$attempt","Heartbeat",{}]""")
                val answer = WampMessage.parse(next())
                if (answer?.msgId == "probe-$attempt" && answer.errorDescription == "Rejected call - shutting down") {
                    return
                }
            }
            throw AssertionError("the server never started shutting down")
        }
    }

    private fun withServer(settings: OcppWampServerSettings, test: Harness.() -> Unit) {
        val events = CopyOnWriteArrayList<OcppErrorEvent>()
        val builtExecutor = AtomicReference<Executor>()
        // returns the very executor the settings build, so that its ownership is unchanged
        val recording = object : OcppWampServerSettings(
            settings.timeoutInMs, settings.maxConcurrentCalls, settings.maxQueuedCalls, settings.maxCallsPerStation
        ) {
            override fun buildCallsExecutor() = settings.buildCallsExecutor().also { builtExecutor.set(it) }
        }
        val wampServer = OcppWampServer.newServer(
            setOf(OCPP_1_6),
            settings = recording,
            errorListener = OcppErrorListener { events.add(it) }
        )
        val port = getFreePort()
        val server = wampServer.asServer(port)
        val harness = Harness(wampServer, server, port, events, builtExecutor)
        wampServer.register(object : OcppWampServerHandler {
            override fun accept(ocppId: CSOcppId) = true
            override fun onAction(meta: WampMessageMeta, msg: WampMessage) = harness.onAction(msg)
        })
        server.start()
        try {
            harness.test()
        } finally {
            harness.close()
        }
    }
}
