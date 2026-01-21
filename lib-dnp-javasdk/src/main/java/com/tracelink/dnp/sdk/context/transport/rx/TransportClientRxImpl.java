package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.HttpsClientRx;
import com.tracelink.dnp.api.context.transport.rx.MemoClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.SQSSubscriberClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;

public class TransportClientRxImpl implements TransportClientRx {

    private final EventClientRx eventClient;
    private final MessageClientRx messageClient;
    private final MemoClientRx memoClient;
    private final HttpsClientRx httpsClient;
    private final SQSSubscriberClientRx sqsSubscriberClient;

    /**
     * Construct the TransportClientRxImpl.
     *
     * @param builder Context builder
     * @param context DNP Context
     */
    public TransportClientRxImpl(DnpContextBuilder builder, DnpContextRx context) {
        this.eventClient = createEventClient(builder);
        this.messageClient = createMessageClient(builder);
        this.memoClient = createMemoClient(builder, context);
        this.httpsClient = createHttpsClient(builder);
        this.sqsSubscriberClient = null;    // TODO
    }

    /**
     * Copy-construct the TransportClientRxImpl.
     *
     * @param client  - Client to copy
     * @param headers - Headers to use
     * @param logger  - New context logger
     * @param context - DNP Context
     */
    public TransportClientRxImpl(TransportClientRx client,
                                 Headers headers,
                                 ContextLogger logger,
                                 DnpContextRx context) {
        this.eventClient = new EventClientRxImpl(client.events(), headers, logger);
        this.messageClient = new MessageClientRxImpl(client.messages(), headers, logger);
        this.memoClient = new MemoClientRxImpl(client.memos(), headers, logger, context);
        this.httpsClient = new HttpsClientRxImpl(client.https(), logger);
        this.sqsSubscriberClient = client.sqsSubscriber();
    }

    /**
     * Init the transport client.
     *
     * @param context DnpContextRx
     */
    public void initialize(DnpContextRx context) {
        ((MessageClientBase) messageClient).initialize(context);
        ((HttpsClientRxImpl) httpsClient).initialize(context);
    }

    @Override
    public EventClientRx events() {
        return eventClient;
    }

    @Override
    public MessageClientRx messages() {
        return messageClient;
    }

    @Override
    public MemoClientRx memos() {
        return memoClient;
    }

    @Override
    public HttpsClientRx https() {
        return httpsClient;
    }

    @Override
    public SQSSubscriberClientRx sqsSubscriber() {
        return sqsSubscriberClient;
    }

    private EventClientRx createEventClient(DnpContextBuilder builder) {
        return new EventClientRxImpl(builder);
    }

    private MessageClientRx createMessageClient(DnpContextBuilder builder) {
        return new MessageClientRxImpl(builder.getLogger(),
                builder.getHeader(),
                builder.getModuleContext(),
                builder.getVertx(),
                eventClient,
                MPFContextReqsCarrier.createContextReqsCarrier(builder));
    }

    private MemoClientRx createMemoClient(DnpContextBuilder builder, DnpContextRx context) {
        return new MemoClientRxImpl(builder, context);
    }

    private HttpsClientRx createHttpsClient(DnpContextBuilder builder) {
        return new HttpsClientRxImpl(builder.getModuleContext(), builder.getLogger(), builder.getVertx());
    }
}
