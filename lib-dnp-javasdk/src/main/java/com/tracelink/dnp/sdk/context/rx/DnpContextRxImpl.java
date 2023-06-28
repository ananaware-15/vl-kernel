package com.tracelink.dnp.sdk.context.rx;

import com.tracelink.dnp.adminutils.EventHeaderUtils;
import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.pojos.authorization.tokenv3.User;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.cache.InstanceCacheClientImpl;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.js.rx.JavaScriptClientRxImpl;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.NoOpCacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.NoOpRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxCacheAdapterImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapterImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WvCacheConfig;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.schema.SchemaType;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.context.worldview.rx.MemCachedClientDelegateCache.getMemCachedDelegate;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getExcludeTldbForApps;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getNamespace;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.isWvEnabled;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.USE_REDIS_FOR_SOLUTION_ID_LOOKUP;
import static com.tracelink.wvcache.WVCacheCompartment.WVDataStoreType.MEMCACHED;

public class DnpContextRxImpl implements DnpContextRx {

    private final ConfigurationClient configurationClient;
    private Headers headers;
    private final ContextLogger logger;
    private PolicyClientRx policyClient;
    private TLAuthzTokenClient tokenClient;
    private TimerClientRx timerClient;
    private SecretClientRx secretClient;
    private final TransportClientRx transportClient;
    private final InstanceCacheClient instanceCacheClient;
    private TranslateClient translateClient;
    private WorldviewClientRx worldviewClient;
    private final MetricClient metricClient;
    private JavaScriptClientRx javaScriptClient;
    private SolutionClient solutionClient;
    private final RedisClient redisClient;
    private final ModuleContext moduleContext;
    private final boolean isLinking;

    /**
     * Construct new DnpContextRxImpl.
     *
     * @param builder - Builder to use for construction
     * @param sample  - timer to capture context building metric
     */
    public DnpContextRxImpl(DnpContextBuilder builder, Timer.Sample sample) {
        this.moduleContext = builder.getModuleContext();
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        // Configuration Client
        Timer configClientTimer = metricRegistry.timer(this.getClass(), "configClientConstructor");
        Timer.Sample clientSample = Timer.start();
        this.configurationClient = new ConfigurationClientImpl(builder.getConfig());
        clientSample.stop(configClientTimer);
        // Logger
        this.logger = builder.getLogger();
        // Transport Client
        Timer transportClientTimer = metricRegistry.timer(this.getClass(), "transportClientConstructor");
        clientSample = Timer.start();
        this.transportClient = new TransportClientRxImpl(builder);
        clientSample.stop(transportClientTimer);
        //Metric Client
        Timer metricClientTimer = metricRegistry.timer(this.getClass(), "metricClientConstructor");
        clientSample = Timer.start();
        this.metricClient = DefaultMetricRegistry.instance(builder.getModuleContext());
        clientSample.stop(metricClientTimer);
        // Instance Cache Client
        Timer instanceCacheClientTimer = metricRegistry.timer(this.getClass(), "instanceCacheClientConstructor");
        clientSample = Timer.start();
        this.instanceCacheClient = new InstanceCacheClientImpl(builder.getModuleContext());
        clientSample.stop(instanceCacheClientTimer);
        // Redis Client
        this.redisClient = builder.getRedisClient();
        // is Linking
        this.isLinking = !builder.isHandlerDisableLinking() && moduleContext.isLinking();
        // Grouped Metrics
        Timer contextConstructorTimer = metricRegistry.timer(this.getClass(),
                "constructor");
        // Init Metrics
        sample.stop(contextConstructorTimer);
    }

    /**
     * Construct new DnpContextRxImpl.
     *
     * @param context - DnpContextRxImpl to copy
     * @param logger  - Logger
     * @param sample  - timer to capture context building metric
     */
    public DnpContextRxImpl(DnpContextRxImpl context, ContextLogger logger, Timer.Sample sample) {
        this.moduleContext = context.moduleContext;
        this.configurationClient = context.configurationClient;
        this.headers = new HeadersImpl(context.headers, logger);
        this.logger = logger;
        this.policyClient = context.policyClient;
        this.tokenClient = context.tokenClient;
        this.timerClient = context.timerClient;
        this.secretClient = context.secretClient;
        this.transportClient = new TransportClientRxImpl(context.transportClient, this.headers, logger);
        this.instanceCacheClient = context.instanceCacheClient;
        this.worldviewClient = context.worldviewClient;
        this.metricClient = context.metricClient;
        this.javaScriptClient = context.javaScriptClient;
        this.solutionClient = context.solutionClient;
        this.redisClient = context.redisClient;
        this.translateClient = context.translateClient;
        this.isLinking = context.isLinking;
        // Grouped Metrics
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        Timer contextConstructorTimer = metricRegistry.timer(this.getClass(),
                "constructor");
        validateFields(this);
        sample.stop(contextConstructorTimer);
    }

    /**
     * Initialize the DnpContextRx.
     *
     * @param builder - Builder to use for construction
     * @return The DnpContextRx
     */
    public Maybe<DnpContextRx> initialize(DnpContextBuilder builder) {

        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        Timer jsClientInitTimer = metricRegistry.timer(this.getClass(), "jsClientInit");
        Timer timerClientInitTimer = metricRegistry.timer(this.getClass(), "timerClientInit");
        Timer headersInitTimer = metricRegistry.timer(this.getClass(), "headersInit");
        Timer policyClientInitTimer = metricRegistry.timer(this.getClass(), "policyClientInit");
        Timer translateClientInitTimer = metricRegistry.timer(this.getClass(), "translateClientInit");
        Timer contextInitializeTimer = metricRegistry.timer(this.getClass(), "initialize");

        var contextInitializeSample = Timer.start();
        jsClientInitTimer.record(() ->
                this.javaScriptClient = new JavaScriptClientRxImpl(builder, this));
        timerClientInitTimer.record(() ->
                this.timerClient = new TimerClientRxImpl(builder.getVertx(), this));
        ((TransportClientRxImpl) transportClient).initialize(this);

        return Single.just(builder)
                .flatMap(bld -> getTokenClient(builder, metricRegistry))
                .map(tc -> {
                    this.tokenClient = tc;
                    return this;
                })
                .map(ctx -> headersInitTimer.record(() -> {
                    this.headers = builder.hasMessage()
                            ? new HeadersImpl(builder.getModuleContext(), builder.getHeader(), this.tokenClient,
                            builder.getMessage(), builder.getLogger())
                            : new HeadersImpl(builder.getModuleContext(), builder.getHeader(), this.tokenClient,
                            builder.getMpfContext(), builder.getLogger());
                    return this;
                }))
                .flatMap(ctx -> getSecretClient(builder, metricRegistry, transportClient, configurationClient))
                .map(smClient -> {
                    this.secretClient = smClient;
                    return this;
                })
                .flatMapMaybe(ctx -> {
                    SolutionIdCache.setStartupContextRx(this);
                    SolutionIdCache.setBuilder(builder);
                    return createSolutionClient(builder, metricRegistry, logger);
                })
                .map(solutionClient -> {
                    this.solutionClient = solutionClient;
                    policyClientInitTimer.record(() -> this.policyClient =
                            new DnpPolicyClientRxImpl(builder, this.tokenClient, solutionClient));
                    translateClientInitTimer.record(() ->
                            this.translateClient = new TranslateClientImpl(builder, solutionClient.id(),
                                    this.headers.event().dataSpace(),
                                    solutionClient.isIgnoreSolutionIdLookupException(), transportClient.events(),
                                    tokenClient.getLocale(), tokenClient.getLanguage()));
                    return this;
                })
                .flatMap(ctx -> createWorldviewClient(builder.getVertx(), this.headers,
                        builder.getModuleContext(), this.tokenClient, builder.getMemcachedClientDelegateMap(),
                        this.redisClient))
                .map(wv -> {
                    this.worldviewClient = wv;
                    return this;
                })
                .flatMap(this::validateFieldsMaybe)
                .doOnEvent((resp, err) -> contextInitializeSample.stop(contextInitializeTimer));
    }

    /**
     * Register miscellaneous functions for lib-admin-utils
     *
     * @param registerLogger the logger
     */
    public static void registerFunctionsForLibAdminUtil(ContextLogger registerLogger) {
        registerLogger.debug("Setup change owner id, processNetwork, authZ lambda");
        EventHeaderUtils.changeOwnerId = (DnpContextRx dnpContextRx, String ownerToBe) -> {
            CoreHeadersImpl eventHeadersImpl = (CoreHeadersImpl) dnpContextRx.headers().event();
            eventHeadersImpl.changeOwnerId(ownerToBe);
            WorldviewClientRxImpl worldviewClientRx = (WorldviewClientRxImpl) dnpContextRx.worldview();
            worldviewClientRx.changeOwnerId(ownerToBe);
        };
        EventHeaderUtils.changeContextualOwnerId = (DnpContextRx dnpContextRx, String contextualOwnerToBe) -> {
            CoreHeadersImpl eventHeadersImpl = (CoreHeadersImpl) dnpContextRx.headers().event();
            eventHeadersImpl.changeContextualOwnerId(contextualOwnerToBe);
            WorldviewClientRxImpl worldviewClientRx = (WorldviewClientRxImpl) dnpContextRx.worldview();
            worldviewClientRx.changeContextualOwnerId(contextualOwnerToBe);
        };
        EventHeaderUtils.changeProcessNetwork = (DnpContextRx dnpContextRx, String processNetworkToBe) -> {
            CoreHeadersImpl eventHeadersImpl = (CoreHeadersImpl) dnpContextRx.headers().event();
            eventHeadersImpl.changeProcessNetwork(processNetworkToBe);
        };
        EventHeaderUtils.changeAuthZToken = (DnpContextRx dnpContextRx, String authZTokenToBe) -> {
            CoreHeadersImpl eventHeadersImpl = (CoreHeadersImpl) dnpContextRx.headers().event();
            eventHeadersImpl.changeAuthZToken(authZTokenToBe);
        };
        EventHeaderUtils.getAuthZToken = (DnpContextRx dnpContextRx) -> {
            CoreHeadersImpl eventHeadersImpl = (CoreHeadersImpl) dnpContextRx.headers().event();
            return eventHeadersImpl.getAuthZToken();
        };
        EventHeaderUtils.getAuthZUser = (DnpContextRx dnpContextRx) -> {
            DnpContextRxImpl dnpContextRxImpl = (DnpContextRxImpl) dnpContextRx;
            return Try.ofNullable(dnpContextRxImpl.tokenClient.getAuthzClaims().get("User"))
                    .flatMapTry(user -> Json.convertValue(user, User.class)
                            .onFailure(ex ->
                                    dnpContextRxImpl.log().error("Error deserializing User portion of the token", ex)))
                    .orElse((User) null);
        };
    }

    private Single<TLAuthzTokenClient> getTokenClient(DnpContextBuilder builder,
                                                      DefaultMetricRegistry metricRegistry) {
        Timer tokenClientInitTimer = metricRegistry.timer(this.getClass(), "tokenClientInit");
        var sample = Timer.start();
        return TLAuthzTokenFactory.getInstance().getTokenClient(builder)
                .doOnEvent((ign, ex) -> sample.stop(tokenClientInitTimer));
    }

    public TLAuthzTokenClient getTokenClient() {
        return tokenClient;
    }

    private Single<SecretClientRx> getSecretClient(DnpContextBuilder builder,
                                                   DefaultMetricRegistry metricRegistry,
                                                   TransportClientRx transportClientRx,
                                                   ConfigurationClient configurationClient) {
        Timer secretClientInitTimer = metricRegistry.timer(this.getClass(), "secretClientInit");
        var sample = Timer.start();
        return SMClientRxFactory.getInstance(builder, transportClientRx, configurationClient)
                .toSingle()
                .doOnEvent((ign, ex) -> sample.stop(secretClientInitTimer));
    }

    private Maybe<SolutionClientImpl> createSolutionClient(DnpContextBuilder builder,
                                                           DefaultMetricRegistry metricRegistry,
                                                           ContextLogger logger) {
        Timer solutionClientInitTimer = metricRegistry.timer(this.getClass(), "solutionClientInit");
        var sample = Timer.start();
        return EventUtils.createSolutionClient(builder, logger, true)
                .doOnEvent((ign, ex) -> sample.stop(solutionClientInitTimer));
    }

    private Maybe<WorldviewClientRx> createWorldviewClient(
            Vertx vertx,
            Headers headers,
            ModuleContext moduleContext,
            TLAuthzTokenClient tokenClient,
            Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap,
            RedisClient redisClient) {

        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        Timer wvClientInitTimer = metricRegistry.timer(this.getClass(), "wvClientInit");

        var sample = Timer.start();
        return getMemcachedRx(vertx, headers, moduleContext, tokenClient, memcachedClientDelegateMap)
                .map(memcachedClientRx ->
                        Pair.of(WorldviewClientRxImpl.builder()
                                        .withMemcached(memcachedClientRx)
                                        .withS3(getS3(vertx, moduleContext, tokenClient, redisClient,
                                                getS3CacheAdapter(memcachedClientRx, moduleContext), this, isLinking))
                                        .withElasticsearch(getElasticsearch(vertx,
                                                headers.event(),
                                                logger,
                                                moduleContext,
                                                tokenClient,
                                                redisClient,
                                                this,
                                                isLinking)),
                                memcachedClientRx))
                .flatMapMaybe(pair -> {
                    WorldviewClientRxImpl.WALRxClientBuilder builder = pair.getLeft();
                    MemcachedClientRxImpl memcachedClientRx = pair.getRight();
                    if (isWvEnabled() && doCreateTldb(headers) && !excludeTldbForApp(headers)) {
                        TLDBClientRxCacheAdapter cacheAdapter = getTldbCacheAdapter(memcachedClientRx, moduleContext);
                        return getTldb(vertx, headers, moduleContext, tokenClient, cacheAdapter)
                                .doOnSuccess(builder::withTLDB)
                                .map(tldb -> builder);
                    } else {
                        return Maybe.fromCallable(() -> builder);
                    }
                })
                .map(WorldviewClientRxImpl.WALRxClientBuilder::build)
                .doOnEvent((ign, ex) -> sample.stop(wvClientInitTimer));
    }

    private Maybe<WorldviewClientRx> createWorldviewClientBasic(
            Vertx vertx,
            Headers headers,
            ModuleContext moduleContext,
            TLAuthzTokenClient tokenClient,
            Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap,
            RedisClient redisClient) {

        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        Timer wvClientInitTimer = metricRegistry.timer(this.getClass(), "wvClientInit");

        var sample = Timer.start();
        return getMemcachedRx(vertx, headers, moduleContext, tokenClient, memcachedClientDelegateMap)
                .map(memcachedClientRx ->
                        Pair.of(WorldviewClientRxImpl.builder()
                                        .withMemcached(memcachedClientRx)
                                        .withS3(getS3Basic(vertx, moduleContext, tokenClient, redisClient,
                                                getS3CacheAdapter(memcachedClientRx, moduleContext), this, isLinking))
                                        .withElasticsearch(getElasticsearch(vertx,
                                                headers.event(),
                                                logger,
                                                moduleContext,
                                                tokenClient,
                                                redisClient,
                                                this,
                                                isLinking)),
                                memcachedClientRx))
                .flatMapMaybe(pair -> {
                    WorldviewClientRxImpl.WALRxClientBuilder builder = pair.getLeft();
                    MemcachedClientRxImpl memcachedClientRx = pair.getRight();
                    if (isWvEnabled() && doCreateTldb(headers) && !excludeTldbForApp(headers)) {
                        TLDBClientRxCacheAdapter cacheAdapter = getTldbCacheAdapter(memcachedClientRx, moduleContext);
                        return getTldb(vertx, headers, moduleContext, tokenClient, cacheAdapter)
                                .doOnSuccess(builder::withTLDB)
                                .map(tldb -> builder);
                    } else {
                        return Maybe.fromCallable(() -> builder);
                    }
                })
                .map(WorldviewClientRxImpl.WALRxClientBuilder::build)
                .doOnEvent((ign, ex) -> sample.stop(wvClientInitTimer));
    }

    private boolean excludeTldbForApp(Headers headers) {
        boolean exclude = getExcludeTldbForApps().contains(headers.event().appName());
        if (exclude) {
            logger.info("DnpContextRx - app {} found in list of apps to skip worldview client",
                    headers.event().appName());
        }
        return exclude;
    }


    private Single<MemcachedClientRxImpl> getMemcachedRx(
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
                getCacheCfg(appName, dataspace, envName),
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

    private Maybe<TLDBClientRx> getTldb(Vertx vertx, Headers headers,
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
                .map(dlgt -> dlgt.setCacheAdapter(cacheAdapter))
                // PowerMockito.whenNew will fail if use TLDBClientRxImpl::new, this will fail unit test
                .map(dlgt -> new TLDBClientRxImpl(dlgt))
                .map(tldb -> tldb.setContext(this))
                .map(tldb -> tldb.setModuleContext(moduleContext))
                .map(tldb -> tldb.setRedisClient(redisClient))
                .map(tldb -> tldb.setWvFactGenerationConfig(
                        WvFactGenerationConfig.createFromConfigMap(moduleContext.getConfigMap())))
                .map(TLDBClientRxImpl::initProcessorChain)
                .map(tldb -> tldb.setAccessControlContext(tokenClient,
                        isLinking, moduleContext.getLinkingOff()));
    }

    private static MemcachedClientRxImpl buildMemcachedClient(MemcachedClientDelegate mcDelegate,
                                                              Vertx vertx,
                                                              ModuleContext moduleContext,
                                                              TLAuthzTokenClient tokenClient,
                                                              DnpContextRx dnpContextRx,
                                                              boolean isLinking) {
        return MemcachedClientRxImpl.getMemcacheClientRx(
                dnpContextRx.log(),
                moduleContext,
                mcDelegate,
                DnpHeaderDataAdapter.from(dnpContextRx.headers().event()),
                AwsHub.getInstance(vertx, moduleContext, dnpContextRx.log()).getSchemaValidator(SchemaType.TLDB),
                WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContextRx.log()));
    }

    private TLDBClientRxCacheAdapter getTldbCacheAdapter(MemcachedClientRx memcachedClientRx,
                                                         ModuleContext moduleContext) {
        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        WvCacheConfig cacheCfg = WvCacheConfig.builder().from(config).build();

        boolean wvCacheEnabled = EnvironmentUtils.getValue("WV_CACHE_ENABLE", false);

        logger.debug("WV_CACHE_ENABLE={},TLDBDataCache={},TLDBQueryCache={},CacheTestMode={},"
                        + "cacheReadLockExpiryTime={}",
                wvCacheEnabled, cacheCfg.isEnableTLDBDataCache(), cacheCfg.isEnableTLDBQueryCache(),
                cacheCfg.isCacheTestMode(), cacheCfg.getCacheReadLockExpiryTime());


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

    private S3ClientRxCacheAdapter getS3CacheAdapter(MemcachedClientRx memcachedClientRx,
                                                     ModuleContext moduleContext) {
        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        WvCacheConfig cacheCfg = WvCacheConfig.builder().from(config).build();

        boolean wvCacheEnabled = EnvironmentUtils.getValue("WV_CACHE_ENABLE", false);
        logger.debug("WV_CACHE_ENABLE={}", wvCacheEnabled);

        CacheInvalidator cacheInvalidator;
        if (wvCacheEnabled && cacheCfg.isEnableS3DataCache()) {
            cacheInvalidator = CacheInvalidator.newInstance(logger);
        } else {
            cacheInvalidator = NoOpCacheInvalidator.newInstance(logger);
        }

        return S3ClientRxCacheAdapterImpl.Builder.newInstance()
                .withMemcachedClient(memcachedClientRx)
                .withLogger(logger)
                .withWvCachingEnabled(wvCacheEnabled)
                .withWvCacheConfig(cacheCfg)
                .withMetricRegistry(new TLDBCacheMetricRegistry(
                        TLDBClientRxCacheAdapterImpl.class,
                        moduleContext))
                .withCacheInvalidator(cacheInvalidator)
                .build();
    }

    private static S3ClientRx getS3(Vertx vertx,
                                    ModuleContext moduleContext,
                                    TLAuthzTokenClient tokenClient,
                                    RedisClient redisClient,
                                    S3ClientRxCacheAdapter cacheAdapter,
                                    DnpContextRx dnpContextRx,
                                    boolean isLinking) {
        S3ClientRxBuilder bldr = new S3ClientRxBuilder();
        bldr.withVertx(vertx)
                .withDnpContextRx(dnpContextRx)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContextRx.headers().event()))
                .withContextLogger(dnpContextRx.log())
                .withPolicyClientRx(dnpContextRx.policy())
                .withMessageClientRx(dnpContextRx.transport().messages())
                .withWvFactGenerationConfig(WvFactGenerationConfig.createFromConfigMap(moduleContext.getConfigMap()))
                .withSolutionClient(dnpContextRx.solution())
                .withRedisClient(redisClient)
                .withEventClientRx(dnpContextRx.transport().events())
                .withCacheAdapter(cacheAdapter)
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContextRx.log(),
                        false));

        return new S3ClientRxFactory(bldr).createClient();
    }

    /**
     * This method is a workaround to allow for the solution client to have the S3 client
     * @param vertx             -vertx
     * @param moduleContext     -moduleContext
     * @param tokenClient       -tokenClient
     * @param redisClient       -redisclient
     * @param cacheAdapter      -cacheAdapter
     * @param dnpContextRx      -dnpContextRx
     * @param isLinking         -isLinking
     * @return A basic S3 client
     */
    public static S3ClientRxImpl getS3Basic(Vertx vertx,
                                            ModuleContext moduleContext,
                                            TLAuthzTokenClient tokenClient,
                                            RedisClient redisClient,
                                            S3ClientRxCacheAdapter cacheAdapter,
                                            DnpContextRx dnpContextRx,
                                            boolean isLinking) {
        S3ClientRxBuilder bldr = new S3ClientRxBuilder();
        bldr.withVertx(vertx)
                .withDnpContextRx(dnpContextRx)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContextRx.headers().event()))
                .withContextLogger(dnpContextRx.log())
                .withMessageClientRx(dnpContextRx.transport().messages())
                .withWvFactGenerationConfig(WvFactGenerationConfig.createFromConfigMap(moduleContext.getConfigMap()))
                .withRedisClient(redisClient)
                .withEventClientRx(dnpContextRx.transport().events())
                .withCacheAdapter(cacheAdapter)
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContextRx.log(),
                        false));

        return (S3ClientRxImpl) new S3ClientRxFactory(bldr).createClientBasic();
    }

    private static ElasticsearchClientRx getElasticsearch(
            Vertx vertx,
            EventHeaders eventHeaders,
            ContextLogger logger,
            ModuleContext moduleContext,
            TLAuthzTokenClient tokenClient,
            RedisClient redisClient,
            DnpContextRx dnpContextRx,
            boolean isLinking) {
        return new ElasticsearchClientRxFactory(logger,
                DnpHeaderDataAdapter.from(eventHeaders),
                moduleContext,
                vertx,
                WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContextRx.log()),
                redisClient,
                dnpContextRx).createClient();

    }

    @Override
    public DnpContextRx createChildContext() {
        Timer.Sample sample = Timer.start();
        return new DnpContextRxImpl(this, logger.createChildLogger(), sample);
    }

    @Override
    public DnpContextRx createChildContext(String childName) {
        Timer.Sample sample = Timer.start();
        return new DnpContextRxImpl(this, logger.createChildLogger(childName), sample);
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
    public InstanceCacheClient instanceCache() {
        return instanceCacheClient;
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
    public SolutionClient solution() {
        return solutionClient;
    }

    @Override
    public JavaScriptClientRx javaScript() {
        return javaScriptClient;
    }

    @Override
    public TranslateClient translate() {
        return translateClient;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public RedisClient getRedisClient() {
        return redisClient;
    }


    public boolean isLinking() {
        return isLinking;
    }

    private Maybe<DnpContextRx> validateFieldsMaybe(DnpContextRx context) {
        return Maybe.fromCallable(() -> validateFields(context));
    }

    private DnpContextRx validateFields(DnpContextRx context) {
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
