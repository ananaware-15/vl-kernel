package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.worldview.AthenaClient;
import com.tracelink.dnp.api.context.worldview.DynamoClient;
import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.api.context.worldview.GlueClient;
import com.tracelink.dnp.api.context.worldview.MemcachedClient;
import com.tracelink.dnp.api.context.worldview.RedisClient;
import com.tracelink.dnp.api.context.worldview.RedshiftClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.timer.TimerClientImpl;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientsCache;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.vertx.reactivex.core.Vertx;

public class DnpContextImpl implements DnpContext {

    private final ConfigurationClient configurationClient;
    private final Headers headers;
    private final ContextLogger logger;
    private final PolicyClient policyClient;
    private final TimerClient timerClient;
    private final TransportClient transportClient;
    private final WorldviewClient worldviewClient;

    private DnpContextImpl(DnpContextBuilder builder) {
        this.configurationClient = new ConfigurationClientImpl(builder.config);
        this.headers = new HeadersImpl(builder.eventHeaders);
        this.logger = builder.logger;
        this.policyClient = null;       // TODO
        this.timerClient = new TimerClientImpl(builder.vertx, builder.logger, builder);
        this.transportClient = null;    // TODO
        this.worldviewClient = initWorldview();
    }

    //TODO replace this by worldview builder when is going to be available
    private WorldviewClient initWorldview() {
        return new WorldviewClient() {
            @Override
            public AthenaClient athena() {
                return null;
            }

            @Override
            public DynamoClient dynamo() {
                return null;
            }

            @Override
            public ElasticSearchClient elasticsearch() {
                return null;
            }

            @Override
            public GlueClient glue() {
                return null;
            }

            @Override
            public MemcachedClient memcached() {
                return null;
            }

            @Override
            public RedisClient redis() {
                return null;
            }

            @Override
            public RedshiftClient redshift() {
                return null;
            }

            @Override
            public S3Client s3() {
                return null;
            }

            @Override
            public TLDBClient tldb() {
                String appName = headers.event().appName();
                String dataspace = headers.event().dataSpace();
                String dbName = String.format("%s-%s-db", appName, dataspace);
                return WorldviewClientsCache.getInstance().getWvClient(DbConfig.builder()
                        .setDbName(dbName)
                        .setAppName(appName)
                        .setDataspace(dataspace)
                        .build())
                        .get();
            }
        };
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

    public static final class DnpContextBuilder {

        private Vertx vertx;
        private JsonObject config;
        private ContextLogger logger;
        private HeadersInternalRequestHeaderV2 eventHeaders;

        private DnpContextBuilder() {
        }

        /**
         * Make a copy of the builder.
         *
         * @return Builder copy
         */
        public DnpContextBuilder copy() {
            return new DnpContextBuilder()
                    .withVertx(vertx)
                    .withConfig(config)
                    .withLogger(logger)
                    .withEventHeaders(eventHeaders);
        }

        public DnpContextBuilder withVertx(Vertx vertx) {
            this.vertx = vertx;
            return this;
        }

        public DnpContextBuilder withConfig(JsonObject config) {
            this.config = config;
            return this;
        }

        public DnpContextBuilder withLogger(ContextLogger logger) {
            this.logger = logger;
            return this;
        }

        public DnpContextBuilder withEventHeaders(HeadersInternalRequestHeaderV2 eventHeaders) {
            this.eventHeaders = eventHeaders;
            return this;
        }

        public DnpContext build() {
            return new DnpContextImpl(this);
        }
    }
}
