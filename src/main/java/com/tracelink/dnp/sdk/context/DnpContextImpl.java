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
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.api.context.worldview.MemcachedClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.policy.DnpPolicyClientImpl;
import com.tracelink.dnp.sdk.context.timer.TimerClientImpl;
import com.tracelink.dnp.sdk.context.transport.TransportClientImpl;
import com.tracelink.dnp.sdk.context.worldview.MemcachedClientImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientImpl;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticSearchClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Maybe;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;

import static com.tracelink.dnp.sdk.context.worldview.rx.MemCachedClientDelegateCache.getMemCachedDelegate;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getNamespace;
import static com.tracelink.wvcache.WVCacheConfigurationSettings.WVDataStoreType.MEMCACHED;

public class DnpContextImpl implements DnpContext {

    private final ConfigurationClient configurationClient;
    private Headers headers;
    private final ContextLogger logger;
    private PolicyClient policyClient;
    private final TimerClient timerClient;
    private final SecretClient secretClient;
    private final TransportClient transportClient;
    private WorldviewClient worldviewClient;
    private final MetricClient metricClient;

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
    public Maybe<DnpContext> initialize(DnpContextBuilder builder) {
        return TLAuthzTokenFactory.getInstance().getTokenClient(builder)
                .toMaybe()
                .flatMap(tokenClient -> {
                    this.headers = new HeadersImpl(builder.getHeader(), tokenClient);
                    this.policyClient = new DnpPolicyClientImpl(builder, tokenClient);
                    return initWorldview(builder.getVertx(), this.headers, builder.getModuleContext(),
                            tokenClient, builder.getMemcachedClientDelegateMap());
                })
                .map(wv -> {
                    this.worldviewClient = wv;
                    return this;
                });
    }

    private Maybe<WorldviewClient> initWorldview(Vertx vertx, Headers headers,
                                                 ModuleContext moduleContext,
                                                 TLAuthzTokenClient tokenClient,
                                                 Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
                                                         memcachedClientDelegateMap) {
        if (EnvironmentUtils.isWvEnabled()) {
            return getTldb(vertx, headers, tokenClient)
                    .flatMap(tldb -> getMemcached(vertx, headers, memcachedClientDelegateMap)
                            .map(memcachedClient -> WorldviewClientImpl.builder()
                                    .withTLDB(tldb)
                                    .withMemcached(memcachedClient)
                                    .withS3(getS3(vertx, moduleContext, tokenClient, this))
                                    .withElasticsearch(getElasticSearch(vertx, headers.event(), logger, moduleContext))
                                    .build()));
        } else {
            return getMemcached(vertx, headers, memcachedClientDelegateMap)
                    .map(memcachedClient -> WorldviewClientImpl.builder()
                            .withMemcached(memcachedClient)
                            .withS3(getS3(vertx, moduleContext, tokenClient, this))
                            .withElasticsearch(getElasticSearch(vertx, headers.event(), logger, moduleContext))
                            .build());
        }

    }

    private Maybe<TLDBClient> getTldb(Vertx vertx, Headers headers, TLAuthzTokenClient tokenClient) {
        String appName = headers.event().appName();
        String dataspace = headers.event().dataSpace();
        String dbName = String.format("%s-%s-db", appName, dataspace);
        return TLDBDelegatorsCache.getInstance()
                .getClient(vertx, DbConfig.builder()
                        .setDbName(dbName)
                        .setAppName(appName)
                        .setDataspace(dataspace)
                        .build())
                .map(TLDBClientImpl::new)
                .map(tldb -> tldb.setContext(this))
                .map(tldb -> tldb.setTLAuthzTokenClient(tokenClient));
    }

    private static S3Client getS3(
            Vertx vertx,
            ModuleContext moduleContext,
            TLAuthzTokenClient tokenClient,
            DnpContext dnpContext) throws Exception {
        AwsClientConfiguration awsClientConfiguration =
                AwsClientConfigRegistry.getConfig(dnpContext.log(), moduleContext);
        S3ClientBuilder bldr = new S3ClientBuilder();
        bldr.withVertx(vertx)
                .withAwsClientConfiguration(awsClientConfiguration)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContext.headers().event()))
                .withContextLogger(dnpContext.log())
                .withPolicyClient(dnpContext.policy())
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        moduleContext.isLinking(),
                        moduleContext.getLinkingOff()))
        ;
        return new S3ClientFactory(bldr).createClient();
    }

    private static ElasticSearchClient getElasticSearch(
            Vertx vertx,
            EventHeaders eventHeaders,
            ContextLogger logger,
            ModuleContext moduleContext) throws Exception {
        return new ElasticSearchClientFactory(logger, DnpHeaderDataAdapter.from(eventHeaders),
                moduleContext, vertx).createClient();
    }

    private Maybe<MemcachedClient> getMemcached(Vertx vertx, Headers headers, Map<WVCacheConfigurationSettings,
            MemcachedClientDelegate> memcachedClientDelegateMap) {
        String appName = headers.event().appName();
        String dataspace = headers.event().dataSpace();
        String envName = getNamespace();
        return getMemCachedDelegate(vertx, WVCacheConfigurationSettings.ofWVDataStore(MEMCACHED)
                .setAppName(appName)
                .setDataspace(dataspace)
                .setEnvName(envName)
                .build(), memcachedClientDelegateMap)
                .map(memcachedClientDelegate -> new MemcachedClientImpl(memcachedClientDelegate, logger))
                .map(memcachedClient -> (MemcachedClient) memcachedClient)
                .toMaybe();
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
