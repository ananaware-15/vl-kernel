package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.sdk.context.ModuleContext;
import org.graalvm.polyglot.HostAccess;

public class TransportClientJs {

    private final ModuleContext moduleContext;
    private final TransportClientRx delegate;
    private final PolyglotInterop interop;
    private final EventClientJs eventClient;
    private final MessageClientJs messageClient;
    private final HttpsClientJs httpsClient;
    private ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;
    private MemoClientJs memoClient;

    /**
     * Construct a TransportClientJs.
     *
     * @param moduleContext - Module context
     * @param delegate      - TransportClientRx
     * @param interop       - JS to Java translator
     */
    public TransportClientJs(ModuleContext moduleContext,
                             TransportClientRx delegate,
                             PolyglotInterop interop) {
        this.moduleContext = moduleContext;
        this.delegate = delegate;
        this.interop = interop;
        this.eventClient = new EventClientJs(delegate.events(), interop);
        this.messageClient = new MessageClientJs(delegate.messages(), interop);
        this.httpsClient = new HttpsClientJs(delegate.https(), interop);
    }

    /**
     * Copy-construct a TransportClientJs.
     *
     * @param client  - existing TransportClientJs
     * @param headers - headers
     * @param logger  - context logger
     * @param context - DNP context
     */
    public TransportClientJs(TransportClientJs client, Headers headers, ContextLogger logger, DnpContextRx context) {
        this.moduleContext = client.moduleContext;
        this.delegate = client.delegate;
        this.interop = client.interop;
        this.eventClient = new EventClientJs(client.eventClient, headers, logger);
        this.messageClient = new MessageClientJs(client.messageClient, headers, logger);
        this.httpsClient = new HttpsClientJs(client.httpsClient, logger, context);
    }

    public void init(ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        this.contextRef = contextRef;
    }

    @JsFunction(description = "Access the client used to send events.",
            parameters = {},
            returnType = @JsReturnType(type = EventClientJs.class))
    @HostAccess.Export
    public EventClientJs events() {
        return eventClient;
    }

    @JsFunction(description = "Access the client used to send messages.",
            parameters = {},
            returnType = @JsReturnType(type = MessageClientJs.class))
    @HostAccess.Export
    public MessageClientJs messages() {
        return messageClient;
    }

    /**
     * Access the client used to send memos.
     *
     * @return MemoClientJs
     */
    @JsFunction(description = "Access the client used to send memos.",
            parameters = {},
            returnType = @JsReturnType(type = MemoClientJs.class))
    @HostAccess.Export
    public MemoClientJs memos() {
        if (memoClient == null) {
            memoClient = new MemoClientJs(moduleContext, delegate.memos(), interop, contextRef);
        }
        return memoClient;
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
