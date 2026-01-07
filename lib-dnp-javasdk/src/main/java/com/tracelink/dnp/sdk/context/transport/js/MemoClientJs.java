package com.tracelink.dnp.sdk.context.transport.js;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.memos.js.PolyglotMessageListener;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.sdk.memos.js.PolyglotMessageListener.CALLBACK_FUNCTION;

@JsClass(displayName = "MemoClient")
public class MemoClientJs {

    @SuppressWarnings("MismatchedQueryAndUpdateOfCollection")
    private static final Map<String, PolyglotMessageListener> LISTENERS = Maps.newConcurrentMap();

    private final ModuleContext moduleContext;
    private final MemoClientRx delegate;
    private final PolyglotInterop polyglotInterop;
    private final ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;

    MemoClientJs(ModuleContext moduleContext,
                 MemoClientRx delegate,
                 PolyglotInterop polyglotInterop,
                 ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        this.moduleContext = moduleContext;
        this.delegate = delegate;
        this.polyglotInterop = polyglotInterop;
        this.contextRef = contextRef;
    }

    @JsFunction(description = "Publishes the payload to all listeners on the given topic.",
            parameters = {
                    @JsParameter(name = "topic",
                            type = String.class,
                            description = "Name of the topic"),
                    @JsParameter(name = "payload",
                            type = GenericTLObject.class,
                            description = "Data to send")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = Long.class,
                    description = "The number of listeners that received the message"))
    @HostAccess.Export
    public Value dispatch(String topic, TLJsonObject payload) {
        var result = delegate.dispatch(topic, payload);
        return polyglotInterop.toAsyncAny(result);
    }

    /**
     * Subscribe to a topic.
     *
     * @param topic    - Name of the topic
     * @param listener - Memo listener
     * @return {@code Promise<String>} - locally unique listener ID
     * @throws BadRequestException Memo listener must have an 'onMessage' function
     */
    @JsFunction(description = "Subscribe to a topic.",
            parameters = {
                    @JsParameter(name = "topic",
                            type = String.class,
                            description = "Name of the topic"),
                    @JsParameter(name = "listener",
                            type = GenericTLObject.class,
                            description = "Memo listener, must have a 'handleMemo' function")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = String.class, description = "Listener ID"))
    @HostAccess.Export
    public Value addListener(String topic, Value listener) throws BadRequestException {
        if (!listener.hasMember(CALLBACK_FUNCTION) || !listener.getMember(CALLBACK_FUNCTION).canExecute()) {
            String msg = String.format("Listener object must have an '%s' function", CALLBACK_FUNCTION);
            throw new BadRequestException(msg);
        }

        PolyglotMessageListener messageListener = new PolyglotMessageListener(moduleContext, listener, contextRef);
        var result = delegate.addListener(topic, PolyglotMessageListener.PAYLOAD_CLASS, messageListener)
                .doOnSuccess(id -> LISTENERS.put(id, messageListener));
        return polyglotInterop.toAsyncString(result);
    }

    /**
     * Remove the topic listener.
     *
     * @param listenerId - Listener ID
     * @return {@code Promise<Void>}
     */
    @JsFunction(description = "Remove the topic listener.",
            parameters = {
                    @JsParameter(name = "listenerId",
                            type = String.class,
                            description = "Listener ID")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = Void.class))
    @HostAccess.Export
    public Value removeListener(String listenerId) {
        var result = delegate.removeListener(listenerId).doOnEvent(ex -> {
            Optional.ofNullable(LISTENERS.get(listenerId)).ifPresent(PolyglotMessageListener::close);
            LISTENERS.remove(listenerId);
        });

        return polyglotInterop.toAsyncEmpty(result);
    }
}
