package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.secret.SecretClient;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.timer.TimerClientImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientsCache;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientImpl;
import com.tracelink.wv.common.model.tcp.DbConfig;

public class DnpContextImpl implements DnpContext {

    private final ConfigurationClient configurationClient;
    private final Headers headers;
    private final ContextLogger logger;
    private final PolicyClient policyClient;
    private final TimerClient timerClient;
    private final SecretClient secretClient;
    private final TransportClient transportClient;
    private final WorldviewClient worldviewClient;

    private DnpContextImpl(DnpContextBuilder builder) {
        this.configurationClient = new ConfigurationClientImpl(builder.getConfig());
        this.headers = new HeadersImpl(builder.getEventHeaders());
        this.logger = builder.getLogger();
        this.policyClient = null;       // TODO
        this.timerClient = new TimerClientImpl(builder);
        this.secretClient = builder.secretClient;
        this.transportClient = null;    // TODO
        this.worldviewClient = initWorldview();
    }

    private WorldviewClient initWorldview() {
        return WorldviewClientImpl.builder()
                .withTLDB(getTldb())
                .build();
    }

    private TLDBClient getTldb() {
        String appName = headers.event().appName();
        String dataspace = headers.event().dataSpace();
        String dbName = String.format("%s-%s-db", appName, dataspace);
        return TLDBClientsCache.getInstance().getClient(DbConfig.builder()
                .setDbName(dbName)
                .setAppName(appName)
                .setDataspace(dataspace)
                .build())
                .get();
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
    public PolicyClient policy() {
        return policyClient;
    }

    @Override
    public TimerClient timer() {
        return timerClient;
    }

    @Override
    public SecretClient secret() {
        return secretClient;
    }

    @Override
    public TransportClient transport() {
        return transportClient;
    }

    @Override
    public WorldviewClient worldview() {
        return worldviewClient;
    }

    public static DnpContextBuilder builder() {
        return new DnpContextBuilder();
    }

    public static final class DnpContextBuilder extends DnpContextBuilderBase<DnpContextBuilder> {
        private SecretClient secretClient;

        private DnpContextBuilder() {
        }

        /**
         * Make a copy of the builder.
         *
         * @return Builder copy
         */
        public DnpContextBuilder copy() {
            return new DnpContextBuilder()
                    .withConfig(getConfig())
                    .withEventHeaders(getEventHeaders())
                    .withLogger(getLogger())
                    .withVertx(getVertx());
        }

        public DnpContextBuilder withSecretClient(SecretClient secretClient) {
            this.secretClient = secretClient;
            return this;
        }

        public DnpContext build() {
            return new DnpContextImpl(this);
        }
    }
}
