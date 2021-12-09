package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.SQSSubscriberClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;

public class TransportClientRxImpl implements TransportClientRx {

    private final EventClientRx eventClient;
    private final MessageClientRx messageClient;
    private final SQSSubscriberClientRx sqsSubscriberClient;

    /**
     * Construct the TransportClientRxImpl.
     *
     * @param builder Context builder
     */
    public TransportClientRxImpl(DnpContextBuilder builder) {
        this.eventClient = createEventClient(builder);
        this.messageClient = new MessageClientRxImpl(builder.getLogger(), builder.getHeader(),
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
    public EventClientRx events() {
        return eventClient;
    }

    @Override
    public MessageClientRx messages() {
        return messageClient;
    }

    @Override
    public SQSSubscriberClientRx sqsSubscriber() {
        return sqsSubscriberClient;
    }

    private EventClientRx createEventClient(DnpContextBuilder builder) {
        return new EventClientRxImpl(builder);
    }
}
