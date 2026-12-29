package com.izivia.ocpp.wamp.client.impl

import com.izivia.ocpp.CSOcppId
import com.izivia.ocpp.OcppVersion
import com.izivia.ocpp.utils.MessageErrorCode
import com.izivia.ocpp.utils.OcppErrorCategory
import com.izivia.ocpp.utils.OcppErrorEvent
import com.izivia.ocpp.utils.OcppErrorListener
import com.izivia.ocpp.utils.notifySafely
import com.izivia.ocpp.wamp.client.ConnectionListener
import com.izivia.ocpp.wamp.client.ConnectionState
import com.izivia.ocpp.wamp.client.NotConnectedException
import com.izivia.ocpp.wamp.client.OcppWampClient
import com.izivia.ocpp.wamp.client.WampOnActionHandler
import com.izivia.ocpp.wamp.core.FrameLog
import com.izivia.ocpp.wamp.core.WampCallManager
import com.izivia.ocpp.wamp.core.internalErrorFor
import com.izivia.ocpp.utils.escapedForLog
import com.izivia.ocpp.wamp.core.logRef
import com.izivia.ocpp.utils.redactedForLog
import com.izivia.ocpp.wamp.messages.WampMessage
import com.izivia.ocpp.wamp.messages.WampMessageMeta
import com.izivia.ocpp.wamp.messages.WampMessageMetaHeaders
import com.izivia.ocpp.wamp.messages.WampMessageType
import kotlinx.coroutines.*
import kotlin.time.Clock
import okhttp3.*
import org.http4k.core.Uri
import org.slf4j.LoggerFactory
import java.io.IOException
import java.net.ConnectException
import java.util.concurrent.*
import javax.net.ssl.HostnameVerifier

/**
 * OCPP-J client over OkHttp.
 *
 * Inbound CALLs are handled on [Dispatchers.IO]. Its threads are shared with the rest of the application, and by
 * default at most 64 of them, or as many as there are cores if that is larger, run at once (system property
 * `kotlinx.coroutines.io.parallelism`). Beyond that, a CALL waits for a thread, and [timeoutInMs] does not count
 * that wait: the server may give up on the CALL before its handler has started.
 *
 * [timeoutInMs] does not bound a handler either: no timer runs against it. Handlers do not suspend, so one that
 * blocks (`Thread.sleep`, a blocking call) holds its thread until it returns, and its answer is sent then, however
 * late. Bounding a handler is up to the caller, with a timeout on the blocking calls it makes: one that never returns
 * keeps its thread for ever and its CALL is never answered, and each such CALL takes one more thread.
 *
 * A handler that throws is answered with a CALLERROR `InternalError` whose description is `Internal error`, as the
 * server answers a failed call, and the failure is reported to the [OcppErrorListener] as a `HANDLER_ERROR`. A
 * [VirtualMachineError] is reported but not answered, and is rethrown.
 *
 * CALLRESULT and CALLERROR messages are handled on the OkHttp reader thread.
 */
class OkHttpOcppWampClient(
    target: Uri,
    val ocppId: CSOcppId,
    val ocppVersion: OcppVersion,
    val timeoutInMs: Long = 30_000,
    private val headers: WampMessageMetaHeaders = emptyList(),
    hostnameVerifier: HostnameVerifier = HostnameVerifier { _, _ -> true },
    private val errorListener: OcppErrorListener? = null
) : OcppWampClient {
    val serverUri = target.path("${target.path.removeSuffix("/")}/$ocppId")

    // the server URI as logs and exception messages show it: without the credentials nor the query string it may carry
    private val loggableServerUri = serverUri.copy(userInfo = "", query = "", fragment = "")

    /** The context of this client in log lines and exception messages: [serverUri] without credentials nor query. */
    val debugContext = "$ocppId -> $loggableServerUri"
    override val state: ConnectionState
        get() = connectionState

    private val handlers = mutableListOf<WampOnActionHandler>()

    private val socketOkHttpClient = OkHttpClient.Builder()
        .readTimeout(timeoutInMs, TimeUnit.MILLISECONDS)
        .connectTimeout(timeoutInMs, TimeUnit.MILLISECONDS)
        .hostnameVerifier(hostnameVerifier)
        .build()

    // orders the caller's threads (connect, close) and OkHttp's (socket callbacks): whether an attempt is still the
    // current one is checked, and the three fields below are written, under this lock. Listeners are never called
    // under it, nor is anything that waits
    private val socketLock = Any()

    @Volatile
    private var wampConnection: WampConnection? = null

    // the latest connection attempt, until it fails or is closed: the callbacks of any other one's socket are stale
    // and ignored
    @Volatile
    private var currentAttempt: ConnectionAttempt? = null

    @Volatile
    private var connectionState: ConnectionState = ConnectionState.DISCONNECTED
        set(value) {
            if (value != field) {
                logger.info("[$debugContext] connection state $field -> $value")
                field = value
            }
        }

    override fun connect(listener: ConnectionListener?) {
        val attempt = asyncConnect(listener)
        val t = attempt.await()
        if (t == null) {
            logger.info("[$debugContext] connected")
            return
        }
        // the failure message may quote the server's answer: only its class and the HTTP status of a refused
        // upgrade are shown, the cause is kept
        val failure = t.javaClass.name + attempt.handshakeStatus?.let { " - HTTP $it" }.orEmpty()
        logger.error("[$debugContext] error when connecting - $failure")
        // an attempt that close() has already ended must not touch the connection opened since
        val wasCurrent = synchronized(socketLock) {
            (attempt === currentAttempt).also { if (it) forgetCurrentAttempt() }
        }
        // a handshake that completes later must not open a connection the caller is told failed
        attempt.webSocket?.cancel()
        // covers both a failure reported by OkHttp and the timeout
        if (wasCurrent) listener?.onConnectionFailure(t)
        throw IOException("[$debugContext] connection failed: $failure", t)
    }

    /**
     * Closes the connection, or aborts the one being opened: the pending [connect] then fails at once, without
     * notifying its listener.
     */
    override fun close() {
        logger.info("[$debugContext] disconnecting")
        val pendingAttempt: ConnectionAttempt?
        val connection: WampConnection?
        synchronized(socketLock) {
            pendingAttempt = currentAttempt.takeIf { connectionState == ConnectionState.CONNECTING }
            connection = wampConnection
            connectionState = ConnectionState.DISCONNECTING
            forgetCurrentAttempt()
        }
        connection?.close(NORMAL_CLOSURE_STATUS, "close")
        pendingAttempt?.abort()
    }

    /** Makes the callbacks of the current attempt's socket stale. Called under [socketLock]. */
    private fun forgetCurrentAttempt() {
        currentAttempt = null
        dropConnection()
    }

    /** Called under [socketLock]. */
    private fun dropConnection() {
        wampConnection = null
        connectionState = ConnectionState.DISCONNECTED
    }

    /** One call to [connect], and the socket it opened. */
    private inner class ConnectionAttempt(val listener: ConnectionListener?) {
        // completed once, with null when connected and with the failure otherwise
        private val outcome = CompletableFuture<Throwable?>()

        // null until newWebSocket returns
        @Volatile
        var webSocket: WebSocket? = null

        // the HTTP status answered to the upgrade request when it was refused, set before the failure is reported
        @Volatile
        var handshakeStatus: Int? = null

        fun succeed() {
            outcome.complete(null)
        }

        fun fail(t: Throwable) {
            outcome.complete(t)
        }

        fun abort() {
            webSocket?.cancel()
            fail(IOException("[$debugContext] closed while connecting"))
        }

        /** Waits for the outcome, for [timeoutInMs] at most, and returns the failure, or null when connected. */
        fun await(): Throwable? = try {
            outcome.get(timeoutInMs, TimeUnit.MILLISECONDS)
        } catch (_: TimeoutException) {
            TimeoutException("connection timed out to $loggableServerUri")
        }
    }

    private fun asyncConnect(listener: ConnectionListener?): ConnectionAttempt {
        val attempt = ConnectionAttempt(listener)
        synchronized(socketLock) {
            if (connectionState != ConnectionState.DISCONNECTED) {
                throw IllegalStateException(
                    "can't async connect to $loggableServerUri when connection state is $connectionState"
                )
            }
            logger.debug("[$ocppId] connecting to $loggableServerUri - current connection state = $connectionState")
            connectionState = ConnectionState.CONNECTING
            // set before the socket is created, since OkHttp may call back before newWebSocket returns
            currentAttempt = attempt
        }

        val request = Request.Builder().url(serverUri.toString())
            .header("Sec-WebSocket-Protocol", ocppVersion.subprotocol)
            .run {
                headers
                    .filter { header -> header.second != null }
                    .foldRight(this) { header, acc ->
                        acc.header(header.first, header.second!!)
                    }
            }
            .build()
        val socketListener = object : WebSocketListener() {
            // a socket whose attempt timed out or was closed, or that a later attempt replaced, must neither change
            // the state of the current one nor notify its listener
            private fun isStale(callback: String): Boolean =
                (attempt !== currentAttempt).also { stale ->
                    if (stale) logger.info("[$ocppId] $callback of a stale web socket ignored")
                }

            override fun onOpen(webSocket: WebSocket, response: Response) {
                val stale = synchronized(socketLock) {
                    isStale("opening").also { if (!it) onConnectedTo(webSocket) }
                }
                if (stale) {
                    webSocket.cancel()
                    return
                }
                attempt.succeed()
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                // the connection it came on is over: nothing is handled nor answered on its behalf
                if (isStale("message")) return
                handleMessage(webSocket, text)
            }

            override fun onClosing(closingWebSocket: WebSocket, code: Int, reason: String) {
                val loggableReason = reason.escapedForLog()
                // answered even when stale: the closing handshake of a socket closed by close() ends here
                closingWebSocket.closeSafely(code, reason)
                val previousState = synchronized(socketLock) {
                    if (isStale("closing")) return
                    logger.warn("[$ocppId] web socket closing $code $loggableReason - state = $connectionState")
                    if (code == CLEANUP_CLOSURE_STATUS) {
                        logger.info("[$ocppId] connection closed to $loggableServerUri due to reconnection")
                        return
                    }
                    connectionState.also { dropConnection() }
                }
                val closed = IOException("[$debugContext] websocket closed: code=$code; reason=$loggableReason")
                when (previousState) {
                    ConnectionState.CONNECTING -> attempt.fail(closed)
                    else -> onConnectionLost(closed)
                }
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                logger.info(
                    "[$ocppId] connection closed to $loggableServerUri - code=$code; reason=${reason.escapedForLog()}"
                )
                synchronized(socketLock) {
                    if (isStale("close")) return
                    dropConnection()
                }
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                val previousState = synchronized(socketLock) {
                    if (isStale("failure")) return
                    connectionState.also { dropConnection() }
                }
                // the failure message may quote the server's answer: only its class is logged
                val failure = t.javaClass.name
                if (previousState == ConnectionState.CONNECTING) {
                    if (t is ConnectException) {
                        logger.warn("[$ocppId] web socket failed to connect to $loggableServerUri: $failure")
                    } else {
                        logger.warn(
                            "[$ocppId] web socket connection failure to $loggableServerUri: $failure",
                            t.redactedForLog()
                        )
                    }
                    attempt.handshakeStatus = response?.code
                    attempt.fail(t)
                } else {
                    logger.warn(
                        "[$ocppId] web socket failure with connection to $loggableServerUri: $failure",
                        t.redactedForLog()
                    )
                    onConnectionLost(t)
                }
            }

            private fun onConnectionLost(t: Throwable) {
                // no effect unless the connection is lost before connect() was told it was open
                attempt.fail(t)
                attempt.listener?.onConnectionLost(t)
            }
        }
        val webSocket = socketOkHttpClient.newWebSocket(request, socketListener)
        attempt.webSocket = webSocket
        // close() may have ended the attempt before there was a socket to cancel
        if (attempt !== currentAttempt) webSocket.cancel()
        return attempt
    }

    private fun handleMessage(webSocket: WebSocket, text: String) {
        FrameLog.inbound("[$ocppId]", text)
        val msg = WampMessage.parse(text)

        if (msg == null) {
            logger.warn("[$ocppId] can't parse wamp message from server - length=${text.length}")
            errorListener?.notifySafely(errorEvent(OcppErrorCategory.PROTOCOL_ERROR))
            return
        }
        when (msg.msgType) {
            WampMessageType.CALL_RESULT, WampMessageType.CALL_ERROR -> {
                // outcoming call result, handled on the reader thread: it does not block, and it must not wait
                // for a pool that call handlers may be occupying while they wait for this very result
                wampConnection?.callManager?.handleResult("[$ocppId]", msg)
            }

            WampMessageType.CALL -> {
                // call handlers block their thread, so they run on the elastic pool meant for blocking work
                CoroutineScope(Dispatchers.IO).launch {
                    try {
                        // incoming call
                        logger.info("[$ocppId] [IN][CALL][REQ] <- ${msg.logRef()} length=${text.length}")
                        val r = try {
                            handlers.asSequence()
                                // use sequence to avoid greedy mapping, to find the first handler with non null result
                                .map { it(WampMessageMeta(ocppVersion, ocppId), msg) }
                                .filterNotNull()
                                .firstOrNull()
                                ?: WampMessage.CallError(
                                    msg.msgId,
                                    MessageErrorCode.INTERNAL_ERROR,
                                    "No handler found",
                                    "{}"
                                ).also {
                                    errorListener?.notifySafely(
                                        errorEvent(
                                            OcppErrorCategory.UNHANDLED_ACTION,
                                            msg,
                                            MessageErrorCode.INTERNAL_ERROR
                                        )
                                    )
                                }
                        } catch (t: Throwable) {
                            // Throwable on purpose, as on the server: a handler failing with an Error is still a
                            // handler failure. A cancellation too: this scope is never cancelled, so it can only
                            // come from the handler. WebsocketClient answers the exceptions of its handlers itself.
                            if (t is VirtualMachineError) {
                                // not answered, as on the server: the JVM may be unable to go on
                                errorListener?.notifySafely(
                                    errorEvent(OcppErrorCategory.HANDLER_ERROR, msg, cause = t)
                                )
                                throw t
                            }
                            // answered, so that the server is not left waiting for its own timeout
                            errorListener?.notifySafely(
                                errorEvent(OcppErrorCategory.HANDLER_ERROR, msg, MessageErrorCode.INTERNAL_ERROR, t)
                            )
                            // logged without its message, which may quote the payload: without a listener, this log
                            // is the only place the failing code line can reach
                            logger.warn(
                                "[$ocppId] ${msg.logRef()} call failed (${OcppErrorCategory.HANDLER_ERROR})" +
                                    " - answered InternalError: ${t.javaClass.name}",
                                t.redactedForLog()
                            )
                            internalErrorFor(msg.msgId)
                        }
                        val json = r.toJson()
                        logger.info("[$ocppId] [IN][CALL][RESP] -> ${r.logRef()} length=${json.length}")
                        FrameLog.outbound("[$ocppId]", json)
                        // on the connection the CALL came on, even if another one replaced it since: that one never
                        // received the CALL. Sending on a closed connection does nothing
                        webSocket.send(json)
                    } catch (e: Throwable) {
                        // logged here rather than by the uncaught exception handler, which prints the message: it
                        // may quote the payload. An error such as NotImplementedError too, but not a failure of the
                        // virtual machine. Nothing is answered: the failure came after the
                        // handler's outcome was decided.
                        if (e is VirtualMachineError) throw e
                        logger.error("[$ocppId] ${msg.logRef()} call failed: ${e.javaClass.name}", e.redactedForLog())
                    }
                }
            }
        }
    }

    private fun errorEvent(
        category: OcppErrorCategory,
        message: WampMessage? = null,
        errorCode: MessageErrorCode? = null,
        cause: Throwable? = null
    ) = OcppErrorEvent(category, ocppId, ocppVersion.subprotocol, message?.action, message?.msgId, errorCode, cause)

    /** Called under [socketLock]. */
    private fun onConnectedTo(connectedWebsocket: WebSocket) {
        if (wampConnection?.websocket == connectedWebsocket) {
            logger.info("[$ocppId] already connected to $loggableServerUri - ignored")
            return
        }

        if (wampConnection != null) {
            logger.warn("connected to new websocket while another one was already open - closing previous one")
            // cleanup call manager and websocket
            wampConnection?.close(CLEANUP_CLOSURE_STATUS, "reconnection")
            wampConnection = null
        }

        wampConnection = WampConnection(
            connectedWebsocket,
            WampCallManager(logger, { m: String -> connectedWebsocket.send(m) }, timeoutInMs)
        )
        connectionState = ConnectionState.CONNECTED
    }

    override fun sendBlocking(message: WampMessage): WampMessage {
        return getCallManager().callBlocking("[$ocppId]", Clock.System.now(), message)
    }

    override fun onAction(handler: WampOnActionHandler) {
        handlers.add(handler)
    }

    private fun getCallManager(): WampCallManager {
        return wampConnection?.callManager
            ?: throw NotConnectedException("not connected to $loggableServerUri")
    }

    /**
     * Closes the web socket, mapping reserved close codes to [NORMAL_CLOSURE_STATUS].
     *
     * OkHttp's [WebSocket.close] throws when given a reserved code. Notably, a peer closing
     * without a status code is reported as 1005 (CLOSE_NO_STATUS_CODE), which is reserved, so
     * echoing it back here would throw. We map any reserved/out-of-range code to 1000.
     */
    private fun WebSocket.closeSafely(code: Int, reason: String?) {
        val safeCode = if (code in 1000..4999 && code !in 1004..1006 && code !in 1015..2999) {
            code
        } else {
            NORMAL_CLOSURE_STATUS
        }
        close(safeCode, reason)
    }

    companion object {
        const val NORMAL_CLOSURE_STATUS = 1000
        const val CLEANUP_CLOSURE_STATUS = 1001

        private val logger = LoggerFactory.getLogger(OkHttpOcppWampClient::class.java)
    }

    class WampConnection(val websocket: WebSocket, val callManager: WampCallManager) {
        fun close(code: Int, reason: String) {
            callManager.close()
            websocket.close(code, reason)
        }
    }
}
