package com.tracelink.dnp.sdk.handlers.events;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DefaultDnpContext;
import com.tracelink.dnp.sdk.handlers.events.impl.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.lang3.tuple.Pair;

import java.util.concurrent.ExecutorService;

import static java.util.Objects.nonNull;

@SuppressWarnings("UnstableApiUsage")
public class DnpEventProcessor<T extends TLObject, V extends TLObject>
        extends DnpBaseEventProcessor<T, V> {

    private DnpEventHandler<T, V> handler;

    DnpEventProcessor(Vertx vertx, ExecutorService threadPool, JsonObject moduleConfig, String licensePlate) {
        super(vertx, threadPool, moduleConfig, licensePlate);
    }

    /**
     * Set event handler.
     *
     * @param handler Synchronous event handler
     * @return This object, for chaining
     */
    public DnpEventProcessor<T, V> withHandler(DnpEventHandler<T, V> handler) {
        this.handler = handler;
        this.requestClass = new TypeReferenceWrapper<>(handler.getRequestType());
        this.responseClass = new TypeReferenceWrapper<>(handler.getResponseType());
        return this;
    }

    @Override
    protected String getLoggerName() {
        return nonNull(handler) ? handler.getClass().getSimpleName() : null;
    }

    @Override
    protected Try<TLHandler> getAnnotationInformation(AnnotationProcessor processor) {
        return processor.getAnnotation(handler.getClass(), TLHandler.class);
    }

    @Override
    protected TLContext buildContext(JsonObject moduleConfig,
                                     HeadersInternalRequestHeaderV2 headers,
                                     ContextLogger logger) {
        // TODO
        return DefaultDnpContext.builder().build();
    }
}
