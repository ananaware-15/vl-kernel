package com.tracelink.dnp.sdk.handlers.events.common;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import io.vertx.reactivex.core.eventbus.Message;

import java.util.Optional;

public class DnpIntermediateRequest<T> {
    private final Message<String> event;
    private final TLContext context;
    private final HeadersInternalRequestHeaderV2 headers;
    private final T payload;
    private final long createTime;
    private Timer.Sample eventHandlerTimerSample;

    private DnpIntermediateRequest(Message<String> event,
                                   TLContext context,
                                   HeadersInternalRequestHeaderV2 headers,
                                   T payload) {
        this.event = event;
        this.context = context;
        this.headers = headers;
        this.payload = payload;
        this.createTime = System.currentTimeMillis();
    }

    public Message<String> event() {
        return event;
    }

    public TLContext context() {
        return context;
    }

    public HeadersInternalRequestHeaderV2 headers() {
        return headers;
    }

    public T payload() {
        return payload;
    }

    public long createTime() {
        return createTime;
    }

    public Try<DnpIntermediateRequest<T>> startTimerTry() {
        return Try.of(() -> eventHandlerTimerSample = Timer.start()).map(x -> this);
    }

    public Single<DnpIntermediateRequest<T>> startTimer() {
        return startTimerTry().toSingle();
    }

    public void recordTimer(Timer eventHandlerTimer) {
        Optional.ofNullable(eventHandlerTimerSample)
                .ifPresent(sample -> sample.stop(eventHandlerTimer));
    }

    public static <X> DnpIntermediateRequestBuilder<X> builder() {
        return new DnpIntermediateRequestBuilder<>();
    }

    public static final class DnpIntermediateRequestBuilder<X> {
        private Message<String> event;
        private TLContext context;
        private HeadersInternalRequestHeaderV2 headers;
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

        public DnpIntermediateRequestBuilder<X> withHeaders(HeadersInternalRequestHeaderV2 headers) {
            this.headers = headers;
            return this;
        }

        public DnpIntermediateRequestBuilder<X> withPayload(X payload) {
            this.payload = payload;
            return this;
        }

        public DnpIntermediateRequest<X> build() {
            return new DnpIntermediateRequest<>(event, context, headers, payload);
        }
    }
}
