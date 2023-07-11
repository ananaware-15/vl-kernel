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
import com.tracelink.dnp.api.context.synchronize.SynchronizationClient;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.worldview.ElasticsearchClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.cache.InstanceCacheClientImpl;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.policy.DnpPolicyClientImpl;
import com.tracelink.dnp.sdk.context.secret.SecretClientImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.synchronize.SynchronizationClientImpl;
import com.tracelink.dnp.sdk.context.timer.TimerClientImpl;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.context.transport.TransportClientImpl;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.MemcachedClientImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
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
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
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
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.rx.MemCachedClientDelegateCache.getMemCachedDelegate;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getExcludeTldbForApps;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getNamespace;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.isWvEnabled;
import static com.tracelink.wvcache.WVCacheCompartment.WVDataStoreType.MEMCACHED;

public class DnpContextImpl implements DnpContext {

    private final ConfigurationClient configurationClient;
    private Headers headers;
    private final ContextLogger logger;
    private PolicyClient policyClient;
    private TLAuthzTokenClient tokenClient;
    private TimerClient timerClient;
    private final SecretClient secretClient;
    private final TransportClient transportClient;
    private TranslateClient translateClient;
    private final InstanceCacheClient instanceCacheClient;
    private WorldviewClient worldviewClient;
    private final MetricClient metricClient;
    private SolutionClient solutionClient;
    private final SynchronizationClient synchronizationClient;
    private final RedisClient redisClient;
    private final boolean isLinking;

    /**
     * Construct new DnpContextImpl.
     *
     * @param builder - Builder to use for construction
     */
    public DnpContextImpl(DnpContextBuilder builder) {
        this.configurationClient = new ConfigurationClientImpl(builder.getConfig());
        this.logger = builder.getLogger();
        this.transportClient = new TransportClientImpl(builder);
        this.instanceCacheClient = new InstanceCacheClientImpl(builder.getModuleContext());
        this.secretClient = new SecretClientImpl();
        this.synchronizationClient = new SynchronizationClientImpl(builder.getModuleContext());
        this.metricClient = DefaultMetricRegistry.instance(builder.getModuleContext());
        this.tokenClient = null;
        this.redisClient = builder.getRedisClient();
        this.isLinking = !builder.isHandlerDisableLinking() && builder.getModuleContext().isLinking();
    }

    /**
     * Construct new DnpContextImpl.
     *
     * @param context - DnpContextImpl to copy
     * @param logger  - Logger
     */
    public DnpContextImpl(DnpContextImpl context, ContextLogger logger) {
        this.configurationClient = context.configurationClient;
        this.headers = new HeadersImpl(context.headers, logger);
        this.logger = logger;
        this.policyClient = context.policyClient;
        this.tokenClient = context.tokenClient;
        this.timerClient = context.timerClient;
        this.secretClient = context.secretClient;
        this.synchronizationClient = context.synchronizationClient;
        this.transportClient = new TransportClientImpl(context.transportClient, this.headers, logger);
        this.instanceCacheClient = context.instanceCacheClient;
        this.worldviewClient = context.worldviewClient;
        this.metricClient = context.metricClient;
        this.solutionClient = context.solutionClient;
        this.redisClient = context.redisClient;
        this.translateClient = context.translateClient;
        this.isLinking = context.isLinking;

        validateFields(this);
    }

    /**
     * Initialize the DnpContext.
     *
     * @param builder - Builder to use for construction
     * @return The DnpContext
     */
    public Maybe<DnpContext> initialize(DnpContextBuilder builder) {
        this.timerClient = new TimerClientImpl(builder.getVertx(), this);
        ((TransportClientImpl) transportClient).initialize(this);
        return createTokenClient(builder)
                .map(tc -> {
                    this.tokenClient = tc;
                    return this;
                })
                .map(dnpContext -> {
                    this.headers = new HeadersImpl(builder.getModuleContext(), builder.getHeader(), this.tokenClient,
                            builder.getMpfContext(), builder.getLogger());
                    return this;
                })
                .flatMapMaybe(dnpContext -> {
                    SolutionIdCache.setStartupContext(this);
                    SolutionIdCache.setBuilder(builder);
                    return EventUtils.createSolutionClient(builder, logger, false);
                })
                .map(solutionClient -> {
                    this.solutionClient = solutionClient;
                    this.policyClient = new DnpPolicyClientImpl(builder, this.tokenClient, solutionClient);
                    this.translateClient = new TranslateClientImpl(builder, solutionClient.id(),
                            this.headers.event().dataSpace(), solutionClient.isS3SolutionIdFallback(),
                            transportClient.events(), tokenClient.getLocale(), tokenClient.getLanguage());
                    return this;
                })
                .flatMap(dnpContext -> createWorldviewClient(builder.getVertx(), this.headers,
                        builder.getModuleContext(), this.tokenClient, builder.getMemcachedClientDelegateMap(),
                        this.redisClient))
                .map(wv -> {
                    this.worldviewClient = wv;
                    return this;
                })
                .flatMap(this::validateFieldsMaybe);
    }

    private Single<TLAuthzTokenClient> createTokenClient(DnpContextBuilder builder) {
        return TLAuthzTokenFactory.getInstance().getTokenClient(builder);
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
                                              .withS3(getS3(vertx, moduleContext, tokenClient, redisClient,
                                                      this, isLinking))
                                              .withElasticsearch(getElasticsearch(vertx,
                                                      headers.event(),
                                                      logger,
                                                      moduleContext,
                                                      tokenClient,
                                                      redisClient,
                                                      this,
                                                      isLinking)),
                                              memcachedClient))
                    .flatMapMaybe(pair -> {
                        WorldviewClientImpl.WALClientBuilder builder = pair.getLeft();
                        MemcachedClientImpl memcachedClient = pair.getRight();
                        if (isWvEnabled() && doCreateTldb(headers) && !excludeTldbForApp(headers)) {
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

    private boolean excludeTldbForApp(Headers headers) {
        boolean exclude = getExcludeTldbForApps().contains(headers.event().appName());
        if (exclude) {
            logger.info("DnpContext - app {} found in list of apps to skip worldview client",
                    headers.event().appName());
        }
        return exclude;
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
                .map(dlgt -> buildMemcachedClient(dlgt, vertx, moduleContext, tokenClient, this, isLinking));
    }

    private WVCacheConfigurationSettings getCacheCfg(String appName, String dataspace, String env) {
        return WVCacheConfigurationSettings.ofWVDataStore(MEMCACHED)
                .setAppName(appName)
                .setDataspace(dataspace)
                .setEnvName(env)
                .build();
    }


    private static boolean doCreateTldb(Headers headers) {
        return !GlobalConstants.DNP_RUNTIME_APP_NAME.equals(headers.event().appName());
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
                        isLinking, moduleContext.getLinkingOff()));
    }

    private static MemcachedClientImpl buildMemcachedClient(MemcachedClientDelegate mcDelegate,
                                                            Vertx vertx,
                                                            ModuleContext moduleContext,
                                                            TLAuthzTokenClient tokenClient,
                                                            DnpContext dnpContext,
                                                            boolean isLinking) {
        return MemcachedClientImpl.getMemcacheClient(
                dnpContext.log(),
                moduleContext,
                mcDelegate,
                DnpHeaderDataAdapter.from(dnpContext.headers().event()),
                AwsHub.getInstance(vertx, moduleContext, dnpContext.log()).getSchemaValidator(SchemaType.TLDB),
                WvAccessControls.create(tokenClient,
                        isLinking,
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
            DnpContext dnpContext,
            boolean isLinking) {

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
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContext.log(),
                        true));

        return new S3ClientFactory(bldr).createClient();
    }

    /**
     * This method is a workaround to allow for the solution client to have the S3 client. In general one should use
     * getS3 and not getS3NoPolicyClient. The only reason to do this is during the initialization of the
     * DnpContextRxImpl because when the WVClient (and therefore the S3 client) is created it is after the
     * SolutionClient is created. But the solution client needs to access the S3 client. So this is a limited scope
     * S3Client that should only be used for the purposes of using getUnmodeledObjectAsBytesForTargetApplication()
     * No other S3Client(Rx)Impl functions are tested and any involving the SolutionClient or PolicyClient
     * may be unstable.
     * @param vertx             -vertx
     * @param moduleContext     -moduleContext
     * @param tokenClient       -tokenClient
     * @param redisClient       -redisclient
     * @param dnpContext        -dnpContext
     * @param isLinking         -isLinking
     * @return An S3 client with no policyClient
     */
    public S3ClientImpl getS3NoPolicyClient(Vertx vertx,
                                            ModuleContext moduleContext,
                                            TLAuthzTokenClient tokenClient,
                                            RedisClient redisClient,
                                            DnpContext dnpContext,
                                            boolean isLinking) {
        S3ClientBuilder bldr = new S3ClientBuilder();
        bldr.withVertx(vertx)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContext.headers().event()))
                .withContextLogger(dnpContext.log())
                .withWvFactGenerationConfig(WvFactGenerationConfig.createFromConfigMap(moduleContext.getConfigMap()))
                .withRedisClient(redisClient)
                .withMessageClient(dnpContext.transport().messages())
                .withEventClient(dnpContext.transport().events())
                .withWvFactGenerationConfig(WvFactGenerationConfig.createFromConfigMap(moduleContext.getConfigMap()))
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContext.log(),
                        true));

        return (S3ClientImpl) new S3ClientFactory(bldr).createClientNoPolicyClient();
    }

    private static ElasticsearchClient getElasticsearch(
            Vertx vertx,
            EventHeaders eventHeaders,
            ContextLogger logger,
            ModuleContext moduleContext,
            TLAuthzTokenClient tokenClient,
            RedisClient redisClient,
            DnpContext dnpContext,
            boolean isLinking) {
        return new ElasticsearchClientFactory(logger,
                DnpHeaderDataAdapter.from(eventHeaders),
                moduleContext,
                vertx,
                WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContext.log()),
                redisClient,
                dnpContext.solution()).createClient();
    }

    @Override
    public DnpContext createChildContext() {
        return new DnpContextImpl(this, logger.createChildLogger());
    }

    @Override
    public DnpContext createChildContext(String childName) {
        return new DnpContextImpl(this, logger.createChildLogger(childName));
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

    @Override
    public SynchronizationClient synchronization() {
        return synchronizationClient;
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

    public TLAuthzTokenClient getTokenClient() {
        return tokenClient;
    }

    public RedisClient getRedisClient() {
        return redisClient;
    }

    public boolean isLinking() {
        return isLinking;
    }
}
