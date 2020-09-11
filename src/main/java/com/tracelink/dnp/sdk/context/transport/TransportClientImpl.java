package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.SQSSubscriberClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;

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
                builder.getModuleContext(), builder.getVertx());
        this.sqsSubscriberClient = null;    // TODO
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
        return new EventClientImpl(builder.getVertx(),
                PrefixLookupRegistry.getPrefixLookupManager(),
                builder.getHeader(),
                builder.getLogger());
    }
}
