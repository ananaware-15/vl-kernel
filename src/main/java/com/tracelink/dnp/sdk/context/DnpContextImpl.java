package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.secret.SecretClient;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.worldview.ElasticsearchClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.cache.InstanceCacheClientImpl;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.policy.DnpPolicyClientImpl;
import com.tracelink.dnp.sdk.context.secret.SecretClientImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.timer.TimerClientImpl;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.context.transport.EventClientImpl;
import com.tracelink.dnp.sdk.context.transport.TransportClientImpl;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.MemcachedClientImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientImpl;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.NoOpRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapterImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WvCacheConfig;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wv.common.util.WorldviewDatabaseUtils;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.rx.MemCachedClientDelegateCache.getMemCachedDelegate;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getNamespace;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.isWvEnabled;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DISABLE_SOLUTION_ID_LOOKUP_KEY;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.SOLUTION_ID_KEY;
import static com.tracelink.wvcache.WVCacheCompartment.WVDataStoreType.MEMCACHED;

public class DnpContextImpl implements DnpContext {

    private final ConfigurationClient configurationClient;
    private Headers headers;
    private final ContextLogger logger;
    private PolicyClient policyClient;
    private TLAuthzTokenClient tokenClient;
    private final TimerClient timerClient;
    private final SecretClient secretClient;
    private final TransportClient transportClient;
    private TranslateClient translateClient;
    private final InstanceCacheClient instanceCacheClient;
    private WorldviewClient worldviewClient;
    private final MetricClient metricClient;
    private SolutionClient solutionClient;
    private final RedisClient redisClient;

    /**
     * Construct new DnpContextImpl.
     *
     * @param builder - Builder to use for construction
     */
    public DnpContextImpl(DnpContextBuilder builder) {
        this.configurationClient = new ConfigurationClientImpl(builder.getConfig());
        this.logger = builder.getLogger();
        this.timerClient = new TimerClientImpl(builder, this);
        this.transportClient = new TransportClientImpl(builder);
        this.instanceCacheClient = new InstanceCacheClientImpl(builder.getModuleContext());
        this.secretClient = new SecretClientImpl();
        this.metricClient = DefaultMetricRegistry.instance(builder.getModuleContext());
        this.tokenClient = null;
        this.redisClient = builder.getRedisClient();
    }

    /**
     * Construct new DnpContextImpl.
     *
     * @param context - DnpContextImpl to copy
     * @param logger  - Logger
     */
    public DnpContextImpl(DnpContextImpl context, ContextLogger logger) {
        this.configurationClient = context.configurationClient;
        this.headers = context.headers;
        this.logger = logger;
        this.policyClient = context.policyClient;
        this.tokenClient = context.tokenClient;
        this.timerClient = context.timerClient;
        this.secretClient = context.secretClient;
        this.transportClient = context.transportClient;
        this.instanceCacheClient = context.instanceCacheClient;
        this.worldviewClient = context.worldviewClient;
        this.metricClient = context.metricClient;
        this.solutionClient = context.solutionClient;
        this.redisClient = context.redisClient;
        this.translateClient = context.translateClient;

        validateFields(this);
    }

    /**
     * Initialize the DnpContext.
     *
     * @param builder - Builder to use for construction
     * @return The DnpContext
     */
    public Maybe<DnpContext> initialize(DnpContextBuilder builder) {
        return createTokenClient(builder).map(tc -> {
            this.tokenClient = tc;
            return this;
        }).map(dnpContext -> {
            this.headers = new HeadersImpl(builder.getModuleContext(), builder.getHeader(), this.tokenClient,
                    builder.getMpfContext(), builder.getLogger());
            return this;
        }).flatMapMaybe(dnpContext -> createSolutionClient(builder))
                .map(solutionClient -> {
                    this.solutionClient = solutionClient;
                    this.policyClient = new DnpPolicyClientImpl(builder, this.tokenClient, solutionClient);
                    this.translateClient = new TranslateClientImpl(builder, solutionClient.id(),
                            transportClient.events());
                    return this;
                })
                .flatMap(dnpContext -> createWorldviewClient(builder.getVertx(), this.headers,
                        builder.getModuleContext(), this.tokenClient, builder.getMemcachedClientDelegateMap(),
                        this.redisClient))
                .map(wv -> {
                    this.worldviewClient = wv;
                    return this;
                }).flatMap(this::validateFieldsMaybe);
    }

    private Single<TLAuthzTokenClient> createTokenClient(DnpContextBuilder builder) {
        return TLAuthzTokenFactory.getInstance().getTokenClient(builder);
    }

    private Maybe<SolutionClientImpl> createSolutionClient(DnpContextBuilder builder) {
        return Maybe.fromCallable(() -> {
            HeadersInternalRequestHeaderV2 header = builder.getHeader();
            String processNetworkId = header.getProcessNetworkId();

            HeaderContextV2 headerContext = header.getContext();
            String appName = headerContext.getAppName();
            String ownerId = headerContext.getOwnerId();

            EventClient eventClient = new EventClientImpl(builder);
            String disableSolutionIdLookupString =
                    (String) builder.getModuleContext().getConfigMap().get(DISABLE_SOLUTION_ID_LOOKUP_KEY);
            boolean disableSolutionIdLookup = Boolean.parseBoolean(disableSolutionIdLookupString);
            logger.trace("disable SolutionId lookup ? {}", disableSolutionIdLookup);
            String solutionId;
            if (disableSolutionIdLookup) {
                solutionId = StringUtils.defaultString(
                        (String) builder.getModuleContext().getConfigMap().get(SOLUTION_ID_KEY));
            } else {
                solutionId = SolutionIdCache.getSolutionId(
                        appName, ownerId, processNetworkId, eventClient, this.logger).orElse(StringUtils.EMPTY);
            }
            return new SolutionClientImpl(solutionId, eventClient, this.logger,
                    Triple.of(processNetworkId, appName, ownerId));
        });
    }

    private Maybe<WorldviewClient> createWorldviewClient(
            Vertx vertx,
            Headers headers,
            ModuleContext moduleContext,
            TLAuthzTokenClient tokenClient,
            Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap,
            RedisClient redisClient) {

        return getMemcached(vertx, headers, moduleContext, tokenClient, memcachedClientDelegateMap)
                .map(memcachedClient ->
                             Pair.of(WorldviewClientImpl.builder()
                                              .withMemcached(memcachedClient)
                                              .withS3(getS3(vertx, moduleContext, tokenClient, redisClient, this))
                                              .withElasticsearch(getElasticsearch(vertx,
                                                      headers.event(),
                                                      logger,
                                                      moduleContext,
                                                      tokenClient,
                                                      redisClient,
                                                      this)),
                                              memcachedClient))
                    .flatMapMaybe(pair -> {
                        WorldviewClientImpl.WALClientBuilder builder = pair.getLeft();
                        MemcachedClientImpl memcachedClient = pair.getRight();
                        if (isWvEnabled()) {
                            TLDBClientRxCacheAdapter cacheAdapter =
                                    getTldbCacheAdapter(memcachedClient.getRx(), moduleContext);
                            return getTldb(vertx, headers, moduleContext, tokenClient, cacheAdapter)
                                    .doOnSuccess(builder::withTLDB)
                                    .map(tldb -> builder);
                        } else {
                            return Maybe.fromCallable(() -> builder);
                        }
                    })
                .map(WorldviewClientImpl.WALClientBuilder::build);
    }

    private Single<MemcachedClientImpl> getMemcached(
            Vertx vertx,
            Headers headers,
            ModuleContext moduleContext,
            TLAuthzTokenClient tokenClient,
            Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap) {

        String appName = headers.event().appName();
        String dataspace = headers.event().dataSpace();
        String envName = getNamespace();
        return getMemCachedDelegate(vertx,
                DefaultMetricRegistry.instance(moduleContext),
                getCacheCfg(appName,dataspace,envName),
                memcachedClientDelegateMap)
                .map(dlgt -> buildMemcachedClient(dlgt, vertx, moduleContext, tokenClient, this));
    }

    private WVCacheConfigurationSettings getCacheCfg(String appName, String dataspace, String env) {
        return WVCacheConfigurationSettings.ofWVDataStore(MEMCACHED)
                .setAppName(appName)
                .setDataspace(dataspace)
                .setEnvName(env)
                .build();
    }


    private Maybe<TLDBClient> getTldb(Vertx vertx, Headers headers,
                                      ModuleContext moduleContext,
                                      TLAuthzTokenClient tokenClient,
                                      TLDBClientRxCacheAdapter cacheAdapter) {
        String appName = headers.event().appName();
        String dataspace = headers.event().dataSpace();
        String dbName = String.format("%s-%s-db", appName, dataspace);

        return TLDBDelegatorsCache.getInstance()
                .getClient(vertx, moduleContext, DbConfig.builder()
                        .setDbName(dbName)
                        .setAppName(appName)
                        .setDataspace(dataspace)
                        .build())
                .map(dlgt -> dlgt.setCacheAdapter(cacheAdapter)) //TLDBDelegator uses the Rx impl
                .map(TLDBClientImpl::new)
                .map(tldb -> tldb.setContext(this))
                .map(tldb -> tldb.setModuleContext(moduleContext))
                .map(tldb -> tldb.setRedisClient(redisClient))
                .map(tldb -> tldb.setWvFactGenerationConfig(
                        WvFactGenerationConfig.createFromConfigMap(moduleContext.getConfigMap())))
                .map(TLDBClientImpl::initProcessorChain)
                .map(tldb -> tldb.setAccessControlContext(tokenClient,
                        moduleContext.isLinking(), moduleContext.getLinkingOff()));
    }

    private static MemcachedClientImpl buildMemcachedClient(MemcachedClientDelegate mcDelegate,
                                                            Vertx vertx,
                                                            ModuleContext moduleContext,
                                                            TLAuthzTokenClient tokenClient,
                                                            DnpContext dnpContext) {
        return MemcachedClientImpl.getMemcacheClient(
                dnpContext.log(),
                moduleContext,
                mcDelegate,
                DnpHeaderDataAdapter.from(dnpContext.headers().event()),
                AwsHub.getInstance(vertx, moduleContext, dnpContext.log()).getSchemaValidator(SchemaType.TLDB),
                WvAccessControls.create(tokenClient,
                        moduleContext.isLinking(),
                        moduleContext.getLinkingOff(),
                        dnpContext.log(),
                        ! WorldviewDatabaseUtils.isEnableAccessControl()));
    }

    private TLDBClientRxCacheAdapter getTldbCacheAdapter(MemcachedClientRx memcachedClientRx,
                                                         ModuleContext moduleContext) {
        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        WvCacheConfig cacheCfg = WvCacheConfig.builder().from(config).build();

        boolean wvCacheEnabled = EnvironmentUtils.getValue("WV_CACHE_ENABLE", false);

        logger.debug("WV_CACHE_ENABLE={},TLDBDataCache={},TLDBQueryCache={},CacheTestMode={} ",
                     wvCacheEnabled, cacheCfg.isEnableTLDBDataCache(), cacheCfg.isEnableTLDBQueryCache(),
                     cacheCfg.isCacheTestMode());

        if (wvCacheEnabled && (cacheCfg.isEnableTLDBDataCache() || cacheCfg.isEnableTLDBQueryCache())) {
            return TLDBClientRxCacheAdapterImpl.Builder.newInstance()
                                                       .withMemcachedClient(memcachedClientRx)
                                                       .withLogger(logger)
                                                       .withWvCachingEnabled(wvCacheEnabled)
                                                       .withWvCacheConfig(cacheCfg)
                                                       .withMetricRegistry(new TLDBCacheMetricRegistry(
                                                               TLDBClientRxCacheAdapterImpl.class,
                                                               moduleContext))
                                                       .withCacheInvalidator(CacheInvalidator.newInstance(logger))
                                                       .build();
        } else {
            return new NoOpRxCacheAdapter();
        }
    }

    private static S3Client getS3(
            Vertx vertx,
            ModuleContext moduleContext,
            TLAuthzTokenClient tokenClient,
            RedisClient redisClient,
            DnpContext dnpContext) {

        S3ClientBuilder bldr = new S3ClientBuilder();
        bldr.withVertx(vertx)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContext.headers().event()))
                .withContextLogger(dnpContext.log())
                .withPolicyClient(dnpContext.policy())
                .withSolutionClient(dnpContext.solution())
                .withRedisClient(redisClient)
                .withMessageClient(dnpContext.transport().messages())
                .withEventClient(dnpContext.transport().events())
                .withWvFactGenerationConfig(WvFactGenerationConfig.createFromConfigMap(moduleContext.getConfigMap()))
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        moduleContext.isLinking(),
                        moduleContext.getLinkingOff(),
                        dnpContext.log(),
                        true));

        return new S3ClientFactory(bldr).createClient();
    }

    private static ElasticsearchClient getElasticsearch(
            Vertx vertx,
            EventHeaders eventHeaders,
            ContextLogger logger,
            ModuleContext moduleContext,
            TLAuthzTokenClient tokenClient,
            RedisClient redisClient,
            DnpContext dnpContext) {
        return new ElasticsearchClientFactory(logger,
                DnpHeaderDataAdapter.from(eventHeaders),
                moduleContext,
                vertx,
                WvAccessControls.create(tokenClient,
                        moduleContext.isLinking(),
                        moduleContext.getLinkingOff(),
                        dnpContext.log()),
                redisClient,
                dnpContext.solution()).createClient();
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
    public InstanceCacheClient instanceCache() {
        return instanceCacheClient;
    }

    @Override
    public WorldviewClient worldview() {
        return worldviewClient;
    }

    @Override
    public MetricClient metric() {
        return metricClient;
    }

    @Override
    public TranslateClient translate() {
        return translateClient;
    }

    @Override
    public SolutionClient solution() {
        return solutionClient;
    }

    private Maybe<DnpContext> validateFieldsMaybe(DnpContext context) {
        return Maybe.fromCallable(() -> validateFields(context));
    }

    private DnpContext validateFields(DnpContext context) {
        List<String> nullFields = FieldUtils.getAllFieldsList(context.getClass()).stream()
                .filter(field -> Try.ofNullable(field)
                        .mapTry(f -> f.get(context))
                        .map(Objects::isNull)
                        .orElse(true))
                .map(Field::getName)
                .collect(Collectors.toList());

        if (!nullFields.isEmpty()) {
            throw new IllegalArgumentException("Context missing fields: " + nullFields);
        }

        return context;
    }
}
