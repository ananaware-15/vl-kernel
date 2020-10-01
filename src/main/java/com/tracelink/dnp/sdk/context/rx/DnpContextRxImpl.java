package com.tracelink.dnp.sdk.context.rx;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticSearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.js.rx.JavaScriptClientRxImpl;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticSearchClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;

import static com.tracelink.dnp.sdk.context.worldview.rx.MemCachedClientDelegateCache.getMemCachedDelegate;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getNamespace;
import static com.tracelink.wvcache.WVCacheConfigurationSettings.WVDataStoreType.MEMCACHED;

public class DnpContextRxImpl implements DnpContextRx {

    private final ConfigurationClient configurationClient;
    private Headers headers;
    private final ContextLogger logger;
    private PolicyClientRx policyClient;
    private final TimerClientRx timerClient;
    private SecretClientRx secretClient;
    private final TransportClientRx transportClient;
    private WorldviewClientRx worldviewClient;
    private final MetricClient metricClient;
    private final JavaScriptClientRx javaScriptClient;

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
        this.metricClient = DefaultMetricRegistry.instance();
        this.javaScriptClient = new JavaScriptClientRxImpl(builder);
    }

    /**
     * Initialize the DnpContextRx.
     *
     * @param builder - Builder to use for construction
     * @return The DnpContextRx
     */
    public Maybe<DnpContextRx> initialize(DnpContextBuilder builder) {
        return TLAuthzTokenFactory.getInstance().getTokenClient(builder)
                .toMaybe()
                .flatMap(tokenClient -> {
                    this.headers = new HeadersImpl(builder.getHeader(), tokenClient);
                    this.policyClient = new DnpPolicyClientRxImpl(builder, tokenClient);
                    return initWorldview(builder.getVertx(), this.headers, builder.getModuleContext(),
                            tokenClient, builder.getMemcachedClientDelegateMap());
                })
                .map(wv -> {
                    this.worldviewClient = wv;
                    return this;
                })
                .flatMap(dnpContextRx -> SMClientRxFactory.getInstance(builder, transportClient, configurationClient))
                .map(smClient -> {
                    this.secretClient = smClient;
                    return this;
                });
    }

    private Maybe<WorldviewClientRx> initWorldview(Vertx vertx, Headers headers,
                                                   ModuleContext moduleContext,
                                                   TLAuthzTokenClient tokenClient,
                                                   Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
                                                           memcachedClientDelegateMap) {
        if (EnvironmentUtils.isWvEnabled()) {
            return getTldb(vertx, headers, tokenClient)
                    .flatMapSingle(tldb -> getMemcachedRx(vertx, headers, memcachedClientDelegateMap)
                            .map(memcachedClientRx -> WorldviewClientRxImpl.builder()
                                    .withTLDB(tldb)
                                    .withMemcached(memcachedClientRx)
                                    .withS3(getS3(vertx, moduleContext, tokenClient, this))
                                    .withElasticsearch(getElasticSearch(vertx, headers.event(), logger, moduleContext))
                                    .build()))
                    .toMaybe();
        } else {
            return getMemcachedRx(vertx, headers, memcachedClientDelegateMap)
                    .map(memcachedClientRx -> WorldviewClientRxImpl.builder()
                            .withMemcached(memcachedClientRx)
                            .withS3(getS3(vertx, moduleContext, tokenClient, this))
                            .withElasticsearch(getElasticSearch(vertx, headers.event(), logger, moduleContext))
                            .build())
                    .toMaybe();
        }

    }

    private Maybe<TLDBClientRx> getTldb(Vertx vertx, Headers headers, TLAuthzTokenClient tokenClient) {
        String appName = headers.event().appName();
        String dataspace = headers.event().dataSpace();
        String dbName = String.format("%s-%s-db", appName, dataspace);
        return TLDBDelegatorsCache.getInstance()
                .getClient(vertx, DbConfig.builder()
                        .setDbName(dbName)
                        .setAppName(appName)
                        .setDataspace(dataspace)
                        .build())
                .map(TLDBClientRxImpl::new)
                .map(tldb -> tldb.setContext(this))
                .map(tldb -> tldb.setTLAuthzTokenClient(tokenClient));
    }

    private static S3ClientRx getS3(
            Vertx vertx,
            ModuleContext moduleContext,
            TLAuthzTokenClient tokenClient,
            DnpContextRx dnpContextRx) throws Exception {
        AwsClientConfiguration awsClientConfiguration =
                AwsClientConfigRegistry.getConfig(dnpContextRx.log(), moduleContext);
        S3ClientRxBuilder bldr = new S3ClientRxBuilder();
        bldr.withVertx(vertx)
                .withAwsClientConfiguration(awsClientConfiguration)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContextRx.headers().event()))
                .withContextLogger(dnpContextRx.log())
                .withPolicyClientRx(dnpContextRx.policy())
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        moduleContext.isLinking(),
                        moduleContext.getLinkingOff()))
        ;
        return new S3ClientRxFactory(bldr).createClient();
    }

    private Single<MemcachedClientRx> getMemcachedRx(Vertx vertx, Headers headers, Map<WVCacheConfigurationSettings,
            MemcachedClientDelegate> memcachedClientDelegateMap) {
        String appName = headers.event().appName();
        String dataspace = headers.event().dataSpace();
        String envName = getNamespace();
        return getMemCachedDelegate(vertx, WVCacheConfigurationSettings.ofWVDataStore(MEMCACHED)
                .setAppName(appName)
                .setDataspace(dataspace)
                .setEnvName(envName)
                .build(), memcachedClientDelegateMap)
                .map(memcachedClientDelegate -> new MemcachedClientRxImpl(memcachedClientDelegate, logger));
    }


    private static ElasticSearchClientRx getElasticSearch(
            Vertx vertx,
            EventHeaders eventHeaders,
            ContextLogger logger,
            ModuleContext moduleContext) throws Exception {
        return new ElasticSearchClientRxFactory(logger, DnpHeaderDataAdapter.from(eventHeaders),
                moduleContext, vertx).createClient();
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

    @Override
    public JavaScriptClientRx javaScript() {
        return javaScriptClient;
    }
}
