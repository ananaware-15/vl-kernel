package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.SQSSubscriberClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;

public class TransportClientImpl implements TransportClient {

    private final EventClient eventClient;
    private final MessageClient messageClient;
    private final SQSSubscriberClient sqsSubscriberClient;

    /**
     * Construct the TransportClientImpl.
     *
     * @param builder Context builder
     */
    public TransportClientImpl(DnpContextBuilder builder) {
        this.eventClient = createEventClient(builder);
        this.messageClient =  new MessageClientImpl(builder.getLogger(), builder.getHeader(),
                builder.getModuleContext(), builder.getVertx(), eventClient, createContextReqsCarrier(builder));
        this.sqsSubscriberClient = null;    // TODO
    }

    /**
     * Creates an mpf context reqs carrier to transport clients down to mpf level to use them.
     *
     * @param builder dnp context builder
     * @return mpf context reqs carrier
     */
    private MPFContextReqsCarrier createContextReqsCarrier(DnpContextBuilder builder) {
        return new MPFContextReqsCarrier(
                builder.getVaultKeyLoader(),
                builder.getPrefixLookupManager(),
                builder.getPolicyVerifier(),
                builder.getJsContextPoolSupplier());
    }

    @Override
    public EventClient events() {
        return eventClient;
    }

    @Override
    public MessageClient messages() {
        return messageClient;
    }

    @Override
    public SQSSubscriberClient sqsSubscriber() {
        return sqsSubscriberClient;
    }

    private EventClient createEventClient(DnpContextBuilder builder) {
        return new EventClientImpl(builder);
    }
}
