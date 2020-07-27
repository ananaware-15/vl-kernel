package com.tracelink.dnp.sdk.context.rx;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.authzclient.policy.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.AwsHubRx;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientsRxCache;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.tcp.DbConfig;

public class DnpContextRxImpl implements DnpContextRx {

    private final ConfigurationClient configurationClient;
    private Headers headers;
    private final ContextLogger logger;
    private PolicyClientRx policyClient;
    private final TimerClientRx timerClient;
    private final SecretClientRx secretClient;
    private final TransportClientRx transportClient;
    private WorldviewClientRx worldviewClient;
    private MetricClient metricClient;

    /**
     * Construct new DnpContextRxImpl.
     *
     * @param builder - Builder to use for construction
     */
    public DnpContextRxImpl(DnpContextBuilder builder) {
        this.configurationClient = new ConfigurationClientImpl(builder.getConfig());
        this.logger = builder.getLogger();
        this.timerClient = new TimerClientRxImpl(builder);
        this.transportClient = new TransportClientRxImpl(builder);
        this.secretClient = null;       // TODO
        this.metricClient = DefaultMetricRegistry.instance();
    }

    /**
     * Initialize the DnpContextRx.
     *
     * @param builder - Builder to use for construction
     * @return The DnpContextRx
     */
    public Try<DnpContextRx> initialize(DnpContextBuilder builder) {
        return TLAuthzTokenFactory.getInstance().getTokenClient(builder)
                .onSuccess(tokenClient -> {
                    this.headers = new HeadersImpl(builder.getHeader(), tokenClient);
                    this.policyClient = new DnpPolicyClientRxImpl(builder, tokenClient);
                    this.worldviewClient = initWorldview(this.headers, builder.getModuleContext());
                })
                .map(x -> this);
    }

    private WorldviewClientRx initWorldview(Headers headers, ModuleContext moduleContext) {
        return WorldviewClientRxImpl.builder()
                .withTLDB(getTldb(headers))
                .withS3(getS3(headers.event(), logger, moduleContext))
                .build();
    }

    private TLDBClientRx getTldb(Headers headers) {
        String appName = headers.event().appName();
        String dataspace = headers.event().dataSpace();
        String dbName = String.format("%s-%s-db", appName, dataspace);
        return TLDBClientsRxCache.getInstance().getClient(DbConfig.builder()
                .setDbName(dbName)
                .setAppName(appName)
                .setDataspace(dataspace)
                .build())
                .get();
    }

    private static S3ClientRx getS3(EventHeaders eventHeaders, ContextLogger logger, ModuleContext moduleContext) {
        return AwsHubRx.getInstance(logger, moduleContext).getS3ClientRx(eventHeaders);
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
    public SecretClientRx secret() {
        return secretClient;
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
    public MetricClient metric() {
        return metricClient;
    }
}
