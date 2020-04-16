package com.tracelink.dnp.sdk.context.rx;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilderBase;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;

public class DnpContextRxImpl implements DnpContextRx {

    private final ConfigurationClient configurationClient;
    private final Headers headers;
    private final ContextLogger logger;
    private final PolicyClientRx policyClient;
    private final TimerClientRx timerClient;
    private final TransportClientRx transportClient;
    private final WorldviewClientRx worldviewClient;

    private DnpContextRxImpl(DnpContextRxBuilder builder) {
        this.configurationClient = new ConfigurationClientImpl(builder.getConfig());
        this.headers = new HeadersImpl(builder.getEventHeaders());
        this.logger = builder.getLogger();
        this.policyClient = null;       // TODO
        this.timerClient = new TimerClientRxImpl(builder);
        this.transportClient = null;    // TODO
        this.worldviewClient = null;    // TODO
    }

    @Override
    public ConfigurationClient configuration() {
        return configurationClient;
    }

    @Override
    public Headers headers() {
        return headers;
    }

    @Override
    public ContextLogger log() {
        return logger;
    }

    @Override
    public PolicyClientRx policy() {
        return policyClient;
    }

    @Override
    public TimerClientRx timer() {
        return timerClient;
    }

    @Override
    public TransportClientRx transport() {
        return transportClient;
    }

    @Override
    public WorldviewClientRx worldview() {
        return worldviewClient;
    }

    @Override
    public SecretClientRx secret() {
        return null;
    }

    public static DnpContextRxBuilder builder() {
        return new DnpContextRxBuilder();
    }

    public static final class DnpContextRxBuilder extends DnpContextBuilderBase<DnpContextRxBuilder> {

        private DnpContextRxBuilder() {
        }

        /**
         * Make a copy of the builder.
         *
         * @return Builder copy
         */
        public DnpContextRxBuilder copy() {
            return new DnpContextRxBuilder()
                    .withConfig(getConfig())
                    .withEventHeaders(getEventHeaders())
                    .withLogger(getLogger())
                    .withVertx(getVertx());
        }

        public DnpContextRx build() {
            return new DnpContextRxImpl(this);
        }
    }
}
