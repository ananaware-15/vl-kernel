package com.tracelink.tde.sdk.events.impl;

import com.tracelink.tde.api.context.Context;
import io.vertx.reactivex.core.eventbus.Message;

public class IntermediateRequest<X> {
    private final Message<String> event;
    private final Context handlerContext;
    private final X payload;

    private IntermediateRequest(Message<String> event, Context handlerContext, X payload) {
        this.event = event;
        this.handlerContext = handlerContext;
        this.payload = payload;
    }

    public static <T> IntermediateRequestBuilder<T> builder() {
        return new IntermediateRequestBuilder<>();
    }

    public Message<String> event() {
        return event;
    }

    public Context handlerContext() {
        return handlerContext;
    }

    public X payload() {
        return payload;
    }


    public static final class IntermediateRequestBuilder<T> {
        private Message<String> event;
        private Context handlerContext;
        private T payload;

        private IntermediateRequestBuilder() {
        }

        public IntermediateRequestBuilder<T> withEvent(Message<String> event) {
            this.event = event;
            return this;
        }

        public IntermediateRequestBuilder<T> withHandlerContext(Context handlerContext) {
            this.handlerContext = handlerContext;
            return this;
        }

        public IntermediateRequestBuilder<T> withPayload(T payload) {
            this.payload = payload;
            return this;
        }

        public IntermediateRequest<T> build() {
            return new IntermediateRequest<>(event, handlerContext, payload);
        }
    }
}