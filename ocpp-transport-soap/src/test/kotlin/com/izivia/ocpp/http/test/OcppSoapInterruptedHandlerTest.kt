package com.izivia.ocpp.http.test

import com.izivia.ocpp.core16.model.heartbeat.HeartbeatReq
import com.izivia.ocpp.core16.model.heartbeat.HeartbeatResp
import com.izivia.ocpp.http.OcppSoapClientTransport
import com.izivia.ocpp.http.OcppSoapServerTransport
import com.izivia.ocpp.http.SoapClientSettings
import com.izivia.ocpp.operation.information.ChargingStationConfig
import com.izivia.ocpp.operation.information.RequestMetadata
import com.izivia.ocpp.soap.RequestSoapMessage
import com.izivia.ocpp.soap16.Ocpp16SoapParser
import com.izivia.ocpp.transport.OcppVersion
import com.izivia.ocpp.transport.receiveMessage
import com.izivia.ocpp.utils.OcppErrorCategory
import com.izivia.ocpp.utils.OcppErrorEvent
import com.izivia.ocpp.utils.OcppErrorListener
import org.http4k.core.HttpHandler
import org.http4k.core.Method
import org.http4k.core.Request
import org.http4k.core.Response
import org.http4k.core.Status.Companion.INTERNAL_SERVER_ERROR
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import strikt.api.expectThat
import strikt.assertions.isEmpty
import strikt.assertions.isEqualTo
import strikt.assertions.isFalse
import strikt.assertions.isSameInstanceAs
import strikt.assertions.isTrue
import strikt.assertions.single
import java.net.SocketTimeoutException
import java.util.concurrent.CancellationException

/**
 * A handler that is interrupted or cancelled is answered like any failing one, and an interruption stays visible to the
 * thread that ran it. The routing handlers are called directly, on the test's own thread, whose flag is then read.
 */
class OcppSoapInterruptedHandlerTest {

    /** Keeps a flag left by a failing test away from the next ones. */
    @AfterEach
    fun clearInterruptFlag() {
        Thread.interrupted()
    }

    @Test
    fun `should restore the interrupt flag when a server handler is interrupted`() {
        val run = callServer(InterruptedException("stopping"))

        expectThat(run.interrupted).isTrue()
        expectFailureAnswered(run)
    }

    @Test
    fun `should restore the interrupt flag when a client callback is interrupted`() {
        val run = callClient(InterruptedException("stopping"))

        expectThat(run.interrupted).isTrue()
        expectFailureAnswered(run)
    }

    @Test
    fun `should not interrupt the thread when a server handler times out on a socket`() {
        // an InterruptedIOException, but a timeout: nobody interrupted the thread
        val run = callServer(SocketTimeoutException("timeout"))

        expectThat(run.interrupted).isFalse()
        expectFailureAnswered(run)
    }

    @Test
    fun `should not interrupt the thread when a client callback times out on a socket`() {
        val run = callClient(SocketTimeoutException("timeout"))

        expectThat(run.interrupted).isFalse()
        expectFailureAnswered(run)
    }

    @Test
    fun `should answer a cancelled server handler instead of rethrowing the cancellation`() {
        val run = callServer(CancellationException("cancelled"))

        expectThat(run.interrupted).isFalse()
        expectFailureAnswered(run)
    }

    @Test
    fun `should answer a cancelled client callback instead of rethrowing the cancellation`() {
        val run = callClient(CancellationException("cancelled"))

        expectThat(run.interrupted).isFalse()
        expectFailureAnswered(run)
    }

    private fun expectFailureAnswered(run: Run) {
        expectThat(run.response.status).isEqualTo(INTERNAL_SERVER_ERROR)
        expectThat(run.response.bodyString()).isEmpty()
        expectThat(run.events).single().and {
            get { category }.isEqualTo(OcppErrorCategory.HANDLER_ERROR)
            get { cause }.isSameInstanceAs(run.failure)
        }
    }

    private class Run(
        val failure: Exception,
        val response: Response,
        val events: List<OcppErrorEvent>,
        /** Whether the calling thread's interrupt flag was set once the call was answered. */
        val interrupted: Boolean
    )

    private fun callServer(failure: Exception): Run = call(failure) { listener ->
        val transport = OcppSoapServerTransport.create(
            path = "/ocpp/soap/",
            ocppSoapParser = Ocpp16SoapParser(),
            ocppVersion = OcppVersion.OCPP_1_6,
            errorListener = listener
        )
        transport.receiveMessage(
            "Heartbeat",
            OcppVersion.OCPP_1_6,
            { _: RequestMetadata, _: HeartbeatReq -> throwing(failure) },
            { ChargingStationConfig(true, null) }
        )
        transport.serverConfig.handler
    }

    private fun callClient(failure: Exception): Run = call(failure) { listener ->
        // never connected: its embedded server would run the callback on another thread
        val client = OcppSoapClientTransport.createClient(
            SoapClientSettings(port = 0, host = "localhost", path = "/ocpp/soap"),
            ocppId = OCPP_ID,
            target = "http://localhost:5002/api",
            ocppSoapParser = Ocpp16SoapParser(),
            errorListener = listener
        )
        client.receiveMessage("Heartbeat") { _: HeartbeatReq -> throwing(failure) }
        client.routeHandler()
    }

    private fun throwing(failure: Exception): HeartbeatResp = throw failure

    private fun call(failure: Exception, handlerWith: (OcppErrorListener) -> HttpHandler): Run {
        val events = mutableListOf<OcppErrorEvent>()
        val handler = handlerWith(OcppErrorListener { events.add(it) })
        val response = handler(Request(Method.POST, "/ocpp/soap/Heartbeat/$OCPP_ID").body(heartbeat))
        return Run(failure, response, events, interrupted = Thread.interrupted())
    }

    private val heartbeat = Ocpp16SoapParser().mapRequestToSoap(
        RequestSoapMessage(
            messageId = "uuid:b70e2eae-bd09-4546-b049-8b2be7ccf578",
            chargingStationId = OCPP_ID,
            action = "Heartbeat",
            from = null,
            to = null,
            payload = HeartbeatReq()
        )
    )

    private companion object {
        const val OCPP_ID = "CS1"
    }
}
