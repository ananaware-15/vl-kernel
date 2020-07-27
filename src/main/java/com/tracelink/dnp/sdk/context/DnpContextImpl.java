package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.secret.SecretClient;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;
import com.tracelink.dnp.sdk.authzclient.policy.DnpPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.timer.TimerClientImpl;
import com.tracelink.dnp.sdk.context.transport.MessageClientImpl;
import com.tracelink.dnp.sdk.context.transport.TransportClientImpl;
import com.tracelink.dnp.sdk.context.worldview.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientsCache;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.tcp.DbConfig;

public class DnpContextImpl implements DnpContext {

    private final ConfigurationClient configurationClient;
    private Headers headers;
    private final ContextLogger logger;
    private PolicyClient policyClient;
    private final TimerClient timerClient;
    private final SecretClient secretClient;
    private final TransportClient transportClient;
    private WorldviewClient worldviewClient;
    private MetricClient metricClient;

    /**
     * Construct new DnpContextImpl.
     *
     * @param builder - Builder to use for construction
     */
    public DnpContextImpl(DnpContextBuilder builder) {
        this.configurationClient = new ConfigurationClientImpl(builder.getConfig());
        this.logger = builder.getLogger();
        this.timerClient = new TimerClientImpl(builder);
        this.transportClient = new TransportClientImpl(builder);
        this.secretClient = null;       // TODO
        this.metricClient = DefaultMetricRegistry.instance();
    }

    /**
     * Initialize the DnpContext.
     *
     * @param builder - Builder to use for construction
     * @return The DnpContext
     */
    public Try<DnpContext> initialize(DnpContextBuilder builder) {
        return TLAuthzTokenFactory.getInstance().getTokenClient(builder)
                .onSuccess(tokenClient -> {
                    this.headers = new HeadersImpl(builder.getHeader(), tokenClient);
                    this.policyClient = new DnpPolicyClientImpl(builder, tokenClient);
                    this.worldviewClient = initWorldview(this.headers, builder.getModuleContext());
                })
                .map(x -> this);
    }

    private WorldviewClient initWorldview(Headers headers, ModuleContext moduleContext) {
        return WorldviewClientImpl.builder()
                .withTLDB(getTldb(headers))
                .withS3(getS3(headers.event(), logger, moduleContext))
                .build();
    }

    private TLDBClient getTldb(Headers headers) {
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

    private static S3Client getS3(EventHeaders eventHeaders, ContextLogger logger, ModuleContext moduleContext) {
        return AwsHub.getInstance(logger, moduleContext).getS3Client(eventHeaders);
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

    @Override
    public MetricClient metric() {
        return metricClient;
    }

    public static DnpContextBuilder builder() {
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX);
    }
}
