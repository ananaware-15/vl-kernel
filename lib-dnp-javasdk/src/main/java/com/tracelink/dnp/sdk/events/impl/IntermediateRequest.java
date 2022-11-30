package com.tracelink.dnp.sdk.events.impl;

import io.vertx.reactivex.core.eventbus.Message;

public class IntermediateRequest<X> {
    private final Message<String> event;
    private final X payload;

    private IntermediateRequest(Message<String> event, X payload) {
        this.event = event;
        this.payload = payload;
    }

    public static <T> IntermediateRequestBuilder<T> builder() {
        return new IntermediateRequestBuilder<>();
    }

    public Message<String> event() {
        return event;
    }

    public X payload() {
        return payload;
    }


    public static final class IntermediateRequestBuilder<T> {
        private Message<String> event;
        private T payload;

        private IntermediateRequestBuilder() {
        }

        public IntermediateRequestBuilder<T> withEvent(Message<String> event) {
            this.event = event;
            return this;
        }

        public IntermediateRequestBuilder<T> withPayload(T payload) {
            this.payload = payload;
            return this;
        }

        public IntermediateRequest<T> build() {
            return new IntermediateRequest<>(event, payload);
        }
    }
}