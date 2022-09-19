package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.context.DnpContext;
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
                builder.getModuleContext(), builder.getVertx(), eventClient,
                MPFContextReqsCarrier.createContextReqsCarrier(builder));
        this.sqsSubscriberClient = null;    // TODO
    }

    /**
     * Init the transport client.
     *
     * @param context DnpContext
     */
    public void initialize(DnpContext context) {
        ((MessageClientBase) messageClient).initialize(context);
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
