package com.tracelink.tde.sdk.events;

import io.vertx.reactivex.core.Vertx;

public class TLEventProcessorFactory {

    private final Vertx vertx;

    public TLEventProcessorFactory(Vertx vertx) {
        this.vertx = vertx;
    }

    /**
     * Create event handler processor. This allows the ability to require more information for the event handler
     * without having to change method.
     * @param handlerData - Data to build handler with
     * @return A fully constructed pipeline
     */
    public TLEventProcessor createEventProcessor(EventHandlerData handlerData) {
        return new TLEventProcessor<>(vertx, handlerData);
//        if (handlerData.useReactive()) {
//            if (handlerData.getPrefix() == null) {
//                return new TLEventProcessor<>(vertx, handlerData.reactiveInstance());
//            }
//            return new TLEventProcessor<>(vertx, handlerData.reactiveInstance(), handlerData.getPrefix());
//        } else {
//            if (handlerData.getPrefix() == null) {
//                return new TLEventProcessor<>(vertx, handlerData.syncInstance());
//            }
//            return new TLEventProcessor<>(vertx, handlerData.syncInstance(), handlerData.getPrefix());
//        }
    }
}
