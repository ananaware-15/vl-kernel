package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.memos.MemoListenerRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import io.reactivex.Completable;

public class MemoClientRxImpl implements MemoClientRx {

    private final HeadersInternalRequestHeaderV2 header;
    private final ContextLogger logger;

    public MemoClientRxImpl(DnpContextBuilder builder) {
        this.header = builder.getHeader();
        this.logger = builder.getLogger();
    }

    public MemoClientRxImpl(Headers headers, ContextLogger logger) {
        this.header = ((HeadersImpl) headers).getRequestHeader();
        this.logger = logger;
    }

    /**
     * Publishes the payload to all listeners on the given topic.
     *
     * @param topic   - Name of the topic
     * @param payload - Data to send
     * @param <T>     - Data type of the payload
     * @return The number of listeners that received the message
     */
    @Override
    public <T extends TLObject> Completable dispatch(String topic, T payload) {
        return Completable.complete();
    }

    /**
     * Subscribe to a topic.
     *
     * @param topic       - Name of the topic
     * @param payloadType - Type of payload to receive
     * @param listener    - Memo listener
     * @param <T>         - Data type of the payload
     * @return Locally unique listener ID
     */
    @Override
    public <T extends TLObject> String addListener(String topic, Class<T> payloadType, MemoListenerRx<T> listener) {
        return "";
    }

    /**
     * Remove the topic listener.
     *
     * @param listenerId - Listener ID
     */
    @Override
    public void removeListener(String listenerId) {

    }
}
