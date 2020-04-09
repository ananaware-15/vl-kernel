package com.tracelink.dnp.sdk.handlers.events.impl;

import com.tracelink.dnp.api.context.TLContext;
import io.vertx.reactivex.core.eventbus.Message;

public class DnpIntermediateRequest<T> {
    private final Message<String> event;
    private final TLContext context;
    private final T payload;

    private DnpIntermediateRequest(Message<String> event, TLContext context, T payload) {
        this.event = event;
        this.context = context;
        this.payload = payload;
    }

    public Message<String> getEvent() {
        return event;
    }

    public TLContext getContext() {
        return context;
    }

    public T getPayload() {
        return payload;
    }

    public static <X> DnpIntermediateRequestBuilder<X> builder() {
        return new DnpIntermediateRequestBuilder<>();
    }

    public static final class DnpIntermediateRequestBuilder<X> {
        private Message<String> event;
        private TLContext context;
        private X payload;

        private DnpIntermediateRequestBuilder() {
        }

        public DnpIntermediateRequestBuilder<X> withEvent(Message<String> event) {
            this.event = event;
            return this;
        }

        public DnpIntermediateRequestBuilder<X> withHandlerContext(TLContext context) {
            this.context = context;
            return this;
        }

        public DnpIntermediateRequestBuilder<X> withPayload(X payload) {
            this.payload = payload;
            return this;
        }

        public DnpIntermediateRequest<X> build() {
            return new DnpIntermediateRequest<>(event, context, payload);
        }
    }
}
