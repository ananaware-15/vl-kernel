package com.tracelink.tde.sdk.events;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLEventHandlerReactive;
import com.tracelink.tde.api.TLObject;
import io.vertx.reactivex.core.Vertx;

public class TLEventProcessorFactory {

    private final Vertx vertx;

    public TLEventProcessorFactory(Vertx vertx) {
        this.vertx = vertx;
    }

    public <T extends TLObject, V extends TLObject> TLEventProcessor
            createEventProcessor(TLEventHandler<T, V> eventHandler) {

        return new TLEventProcessor<>(vertx, eventHandler);
    }

    public <T extends TLObject, V extends TLObject> TLEventProcessor
            createEventProcessor(TLEventHandlerReactive<T, V> eventHandler) {

        return new TLEventProcessor<>(vertx, eventHandler);
    }
}
