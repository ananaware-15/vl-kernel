package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import org.graalvm.polyglot.HostAccess;

public class TransportClientJs {

    private final EventClientJs eventClient;
    private final MessageClientJs messageClient;

    public TransportClientJs(TransportClientRx delegate, PolyglotInterop jsJava) {
        this.eventClient = new EventClientJs(delegate.events(), jsJava);
        this.messageClient = new MessageClientJs(delegate.messages(), jsJava);
    }

    public TransportClientJs(TransportClientJs client, Headers headers, ContextLogger logger) {
        this.eventClient = new EventClientJs(client.eventClient, headers, logger);
        this.messageClient = new MessageClientJs(client.messageClient, headers, logger);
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
}
