package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.graalvm.polyglot.HostAccess;

public class TransportClientJs {

    private final EventClientJs eventClient;
    private final MessageClientJs messageClient;
    private final HttpsClientJs httpsClient;

    /**
     * Construct a TransportClientJs.
     *
     * @param delegate - TransportClientRx
     * @param jsJava   - JS to Java translator
     */
    public TransportClientJs(TransportClientRx delegate, JsJava jsJava) {
        this.eventClient = new EventClientJs(delegate.events(), jsJava);
        this.messageClient = new MessageClientJs(delegate.messages(), jsJava);
        this.httpsClient = new HttpsClientJs(delegate.https(), jsJava, new JsWrapper());
    }

    /**
     * Copy-construct a TransportClientJs.
     *
     * @param client    - existing TransportClientJs
     * @param headers   - headers
     * @param logger    - context logger
     */
    public TransportClientJs(TransportClientJs client, Headers headers, ContextLogger logger) {
        this.eventClient = new EventClientJs(client.eventClient, headers, logger);
        this.messageClient = new MessageClientJs(client.messageClient, headers, logger);
        this.httpsClient = new HttpsClientJs(client.httpsClient, logger);
    }

    @JsFunction(description = "Access the client used to send events",
            parameters = {},
            returnType = @JsReturnType(type = EventClientJs.class))
    @HostAccess.Export
    public EventClientJs events() {
        return eventClient;
    }

    @JsFunction(description = "Access the client used to send messages",
            parameters = {},
            returnType = @JsReturnType(type = MessageClientJs.class))
    @HostAccess.Export
    public MessageClientJs messages() {
        return messageClient;
    }

    @JsFunction(description = "Access the HTTPS client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = HttpsClientJs.class,
                    description = "The HTTPS client instance."))
    @HostAccess.Export
    public HttpsClientJs https() {
        return httpsClient;
    }
}
