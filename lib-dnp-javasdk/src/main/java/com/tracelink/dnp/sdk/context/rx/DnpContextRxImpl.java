package com.tracelink.dnp.sdk.context.rx;

import com.tracelink.dnp.adminutils.EventHeaderUtils;
import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.diag.DiagnosticClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.observe.ObserveClient;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.pojos.authorization.tokenv3.User;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.cache.InstanceCacheClientImpl;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.diag.DiagnosticClientImpl;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.js.rx.JavaScriptClientRxImpl;
import com.tracelink.dnp.sdk.context.observe.ObserveClientImpl;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.synchronize.rx.SynchronizationClientRxImpl;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.NoOpCacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBCacheMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.LakehouseClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.TLS3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.LakehouseClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.NoOpRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.ExtensibleClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxCacheAdapterImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapterImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLS3ClientRxBuilder;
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
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.lang.reflect.Field;
import java.util.AbstractMap;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.authzclient.AuthzConstants.TokenClaimKeyName.USER;
import static com.tracelink.dnp.sdk.context.SchemasRepo.LH_SCHEMAS_KEY;
import static com.tracelink.dnp.sdk.context.worldview.rx.MemCachedClientDelegateCache.getMemCachedDelegate;
import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseCredentialsHelper.LH_ADMIN_USER;
import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseCredentialsHelper.LH_DML_USER;
import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseCredentialsHelper.getLakehouseUserDetails;
import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseCredentialsHelper.invalidateLakehouseUserDetails;
import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseCredentialsHelper.isInvalidCredentialsError;
import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseCredentialsHelper.resetMySqlPool;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getExcludeTldbForApps;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getLakeHouseHost;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getLakeHousePort;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getNamespace;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.isLakeHouseEnabled;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.isWvEnabled;
import static com.tracelink.wv.utils.common.lakehouse.LakehouseUtils.executeDirect;
import static com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils.getDbNameFromSchema;
import static com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils.getTableNameFromSchema;
import static com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils.getAllLakehouseSchemaIds;
import static com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils.getBaseSchemaFromRedisForLakehouse;
import static com.tracelink.wvcache.WVCacheCompartment.WVDataStoreType.MEMCACHED;

public class DnpContextRxImpl implements DnpContextRx {
    private static final String LAKEHOUSE_CONNECTION_HEALTHCHECK_QUERY = "SELECT 1";

    private static final ConcurrentMap<String, Completable> LAKEHOUSE_SCHEMA_INITIALIZERS =
            new ConcurrentHashMap<>();

    private final Vertx vertx;
    private final ConfigurationClient configurationClient;
    private final DiagnosticClient diagnosticClient;
    private Headers headers;
    private final ContextLogger logger;
    private ObserveClient observeClient;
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
    private final SynchronizationClientRx synchronizationClient;
    private final RedisClient redisClient;
    private final ModuleContext moduleContext;
    private final boolean isLinking;

    /**
     * Construct new DnpContextRxImpl.
     *
     * @param builder - Builder to use for construction
     */
    public DnpContextRxImpl(DnpContextBuilder builder) {
        this.vertx = builder.getVertx();
        this.moduleContext = builder.getModuleContext();
        this.configurationClient = new ConfigurationClientImpl(builder.getConfig());
        this.diagnosticClient = new DiagnosticClientImpl(builder);
        this.logger = builder.getLogger();
        this.transportClient = new TransportClientRxImpl(builder);
        this.metricClient = DefaultMetricRegistry.instance(builder.getModuleContext());
        this.instanceCacheClient = new InstanceCacheClientImpl(builder.getModuleContext());
        this.synchronizationClient = new SynchronizationClientRxImpl(builder.getModuleContext());
        this.redisClient = builder.getRedisClient();
        this.isLinking = !builder.isHandlerDisableLinking() && moduleContext.isLinking();
    }

    /**
     * Construct new DnpContextRxImpl.
     *
     * @param context - DnpContextRxImpl to copy
     * @param logger  - Logger
     */
    DnpContextRxImpl(DnpContextRxImpl context, ContextLogger logger) {
        this.vertx = context.vertx;
        this.moduleContext = context.moduleContext;
        this.configurationClient = context.configurationClient;
        this.diagnosticClient = context.diagnosticClient;
        this.headers = new HeadersImpl(context.headers, logger);
        this.logger = logger;
        this.policyClient = context.policyClient;
        this.tokenClient = context.tokenClient;
        this.timerClient = new TimerClientRxImpl(this.vertx, this);
        this.secretClient = context.secretClient;
        this.transportClient = new TransportClientRxImpl(context.transportClient, this.headers, logger);
        this.instanceCacheClient = context.instanceCacheClient;
        this.metricClient = context.metricClient;
        this.javaScriptClient = context.javaScriptClient;
        this.solutionClient = context.solutionClient;
        this.redisClient = context.redisClient;
        this.translateClient = context.translateClient;
        this.synchronizationClient = context.synchronizationClient;
        this.isLinking = context.isLinking;
        this.observeClient = new ObserveClientImpl(logger, moduleContext,
                ((HeadersImpl) headers).getRequestHeader(), tokenClient, transportClient.messages());

        // Create the new WV client last as it depends on the other clients
        this.worldviewClient = ((WorldviewClientRxImpl) context.worldviewClient).clone(this, this.headers, logger);
        validateFields(this);
    }

    /**
     * Initialize the DnpContextRx.
     *
     * @param builder - Builder to use for construction
     * @return The DnpContextRx
     */
    public Maybe<DnpContextRx> initialize(DnpContextBuilder builder) {

        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        final Timer contextInitializeTimer = metricRegistry.timer(this.getClass(), "initialize");

        final var contextInitializeSample = Timer.start();
        this.javaScriptClient = new JavaScriptClientRxImpl(builder, this);
        this.timerClient = new TimerClientRxImpl(builder.getVertx(), this);
        ((TransportClientRxImpl) transportClient).initialize(this);

        return Single.just(builder)
                .flatMap(bld -> getTokenClient(builder, metricRegistry))
                .map(tc -> {
                    this.tokenClient = tc;
                    return this;
                })
                .map(ctx -> {
                    this.headers = builder.hasMessage()
                            ? new HeadersImpl(builder.getModuleContext(), builder.getHeader(), this.tokenClient,
                            builder.getMessage(), builder.getLogger())
                            : new HeadersImpl(builder.getModuleContext(), builder.getHeader(), this.tokenClient,
                            builder.getMpfContext(), builder.getLogger());
                    this.observeClient = new ObserveClientImpl(builder.getLogger(), moduleContext,
                            builder.getHeader(), tokenClient, transportClient.messages());
                    return this;
                })
                .flatMap(ctx -> getSecretClient(builder, transportClient, configurationClient))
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
                    this.policyClient = new DnpPolicyClientRxImpl(builder, this.tokenClient, solutionClient);
                    this.translateClient = new TranslateClientImpl(builder, solutionClient.id(),
                            this.headers.event().dataSpace(),
                            solutionClient.isS3SolutionIdFallback(), transportClient.events(),
                            tokenClient.getLocale(), tokenClient.getLanguage());
                    return this;
                })
                .flatMap(ctx -> createWorldviewClient(builder.getVertx(), this.headers,
                        builder.getModuleContext(), this.tokenClient, builder.getMemcachedClientDelegateMap(),
                        this.redisClient, builder.getS3ClientOwner()))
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
            return Try.ofNullable(dnpContextRxImpl.tokenClient.getAuthzClaims().get(USER))
                    .flatMapTry(user -> Json.convertValue(user, User.class)
                            .onFailure(ex ->
                                    dnpContextRxImpl.log().error("Error deserializing User portion of the token", ex)))
                    .orElse((User) null);
        };
        EventHeaderUtils.getAuthZUserJson = (DnpContextRx dnpContextRx) -> {
            DnpContextRxImpl dnpContextRxImpl = (DnpContextRxImpl) dnpContextRx;
            return Try.ofNullable(dnpContextRxImpl.tokenClient.getAuthzClaims().get(USER))
                    .flatMapTry(userObject -> JsonObject.mapFrom(userObject).onFailure(ex ->
                            dnpContextRxImpl.log()
                                    .error("Error deserializing User portion of the token into JsonObject", ex)))
                    .orElse((JsonObject) null);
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
                                                   TransportClientRx transportClientRx,
                                                   ConfigurationClient configurationClient) {
        return SMClientRxFactory.getInstance(builder, transportClientRx, configurationClient).toSingle();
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
            RedisClient redisClient,
            S3ClientOwner s3ClientOwner) {

        final String metric = "wvClientInit";
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);

        var fullSample = Timer.start();
        var memcachedSample = Timer.start();
        return getMemcachedRx(vertx, headers, moduleContext, tokenClient, memcachedClientDelegateMap)
                .doOnEvent((ign, ex) -> memcachedSample.stop(
                        metricRegistry.timer(getClass(), metric + ".memcached")))
                .map(memcachedClientRx -> {
                    S3ClientRxCacheAdapter cacheAdapter = getS3CacheAdapter(memcachedClientRx, moduleContext);
                    var s3Client = getS3(vertx, moduleContext, tokenClient, redisClient,
                            cacheAdapter,
                            this, isLinking, s3ClientOwner);
                    var extensibleClient = getExtensibleClient(vertx, moduleContext, tokenClient, redisClient,
                            this, isLinking);
                    var esClient = getElasticsearch(vertx,
                            headers.event(),
                            this.log(),
                            moduleContext,
                            tokenClient,
                            redisClient,
                            this,
                            isLinking);
                    var tlS3Client = getTLS3(vertx, moduleContext,
                            tokenClient, redisClient, cacheAdapter,
                            isLinking, s3ClientOwner, s3Client, esClient);
                    var wvClientRx = WorldviewClientRxImpl.builder()
                            .withMemcached(memcachedClientRx)
                            .withS3(s3Client)
                            .withElasticsearch(esClient)
                            .withTLS3Client(tlS3Client)
                            .withExtensibleClient(extensibleClient);
                    return Pair.of(wvClientRx, memcachedClientRx);
                })
                .flatMapMaybe(pair -> {
                    WorldviewClientRxImpl.WALRxClientBuilder builder = pair.getLeft();
                    MemcachedClientRxImpl memcachedClientRx = pair.getRight();
                    if (isWvEnabled() && doCreateTldb(headers) && !excludeTldbForApp(headers)) {
                        var tldbSample = Timer.start();
                        TLDBClientRxCacheAdapter cacheAdapter = getTldbCacheAdapter(memcachedClientRx, moduleContext);
                        return getTldb(vertx, headers, moduleContext, tokenClient, cacheAdapter)
                                .doOnSuccess(builder::withTLDB)
                                .map(tldb -> builder)
                                .doOnEvent((ign, ex) -> tldbSample.stop(
                                        metricRegistry.timer(getClass(), metric + ".tldb")));
                    } else {
                        return Maybe.fromCallable(() -> builder);
                    }
                })
                .flatMapSingle(builder -> {
                    if (isLakeHouseEnabled()) {
                        /// processing lakehouse schemas on scheduler threads
                        processLakehouseSchemas(vertx, moduleContext, redisClient, this);
                        return getLakehouse(vertx, logger, this, headers.event())
                                .map(builder::withLakehouse);
                    }
                    return Single.just(builder);
                }).toMaybe()
                .map(WorldviewClientRxImpl.WALRxClientBuilder::build)
                .doOnEvent((ign, ex) -> fullSample.stop(metricRegistry.timer(getClass(), metric)));
    }

    private static Single<LakehouseClientRxImpl> getLakehouse(Vertx vertx,
                                                              ContextLogger logger,
                                                              DnpContextRx dnpContextRx,
                                                              EventHeaders eventHeaders) {
        return createLakehouseClientWithCredentialRefresh(vertx, logger, dnpContextRx, LH_DML_USER, false);
    }

    private static Single<LakehouseClientRxImpl> createLakehouseClientWithCredentialRefresh(Vertx vertx,
                                                                                            ContextLogger logger,
                                                                                            DnpContextRx dnpContextRx,
                                                                                            String user,
                                                                                            boolean adminClient) {
        return getLakehouseUserDetails(user, dnpContextRx)
                .flatMap(passphrase -> createAndVerifyLakehouseClient(vertx, logger, dnpContextRx,
                        user, passphrase, adminClient))
                .onErrorResumeNext(error -> {
                    if (!isInvalidCredentialsError(error)) {
                        return Single.error(error);
                    }
                    logger.warn("Lakehouse credentials became invalid for user " + user + ", invalidating local cache"
                            + " and retrying once error " + error.getMessage());
                    resetMySqlPool(adminClient, logger);
                    invalidateLakehouseUserDetails(user);
                    return getLakehouseUserDetails(user, dnpContextRx)
                            .flatMap(refreshedPassphrase -> createAndVerifyLakehouseClient(vertx, logger,
                                    dnpContextRx, user, refreshedPassphrase, adminClient));
                });
    }

    private static Single<LakehouseClientRxImpl> createAndVerifyLakehouseClient(Vertx vertx,
                                                                                ContextLogger logger,
                                                                                DnpContextRx dnpContextRx,
                                                                                String user,
                                                                                String passphrase,
                                                                                boolean adminClient) {
        LakehouseClientRxFactory factory = new LakehouseClientRxFactory(logger, dnpContextRx);
        LakehouseClientRxImpl client = adminClient
                ? factory.createAdminClient(vertx, getLakeHouseHost(), getLakeHousePort(), user, passphrase)
                : factory.createClient(vertx, getLakeHouseHost(), getLakeHousePort(), user, passphrase);
        return executeDirect(LAKEHOUSE_CONNECTION_HEALTHCHECK_QUERY, adminClient)
                .map(result -> client);
    }

    private void processLakehouseSchemas(Vertx vertx, ModuleContext moduleContext,
                                         RedisClient redisClient,
                                         DnpContextRx dnpContextRx) {
        getOrCreateLakehouseSchemaInitializer(vertx, moduleContext, redisClient, dnpContextRx)
                .subscribeOn(Schedulers.io())
                .subscribe(
                        () -> dnpContextRx.log().debug(() -> "Lakehouse schema processing completed for module="
                                + moduleContext.getModuleName()),
                        throwable -> dnpContextRx.log().error("Lakehouse schema processing failed for module="
                                + moduleContext.getModuleName(), throwable)
                );
    }

    private Completable getOrCreateLakehouseSchemaInitializer(Vertx vertx, ModuleContext moduleContext,
                                                              RedisClient redisClient,
                                                              DnpContextRx dnpContextRx) {
        String moduleName = moduleContext.getModuleName();
        return LAKEHOUSE_SCHEMA_INITIALIZERS.computeIfAbsent(moduleName, ignored ->
                createLakehouseSchemaInitializer(moduleName, vertx, moduleContext, redisClient, dnpContextRx)
                        .cache());
    }

    private Completable createLakehouseSchemaInitializer(String moduleName, Vertx vertx, ModuleContext moduleContext,
                                                         RedisClient redisClient, DnpContextRx dnpContextRx) {
        if (dnpContextRx.log().isDebugEnabled()) {
            dnpContextRx.log().debug("Processing all schemas for lakehouse for module={}", moduleName);
        }
        return loadAllSchemasFromRedisToSchemasRepo(redisClient, dnpContextRx)
                .flatMapCompletable(schemaMap ->
                        insertLakehouseSchemasInRepo(schemaMap, vertx, dnpContextRx, moduleContext)
                                .doOnError(e -> dnpContextRx.log().error("insertLakehouseSchemasInRepo failed", e))
                                .onErrorComplete()
                                .andThen(createLakehouseDbTables(vertx, moduleContext, dnpContextRx))
                )
                .doOnComplete(() -> {
                    if (dnpContextRx.log().isDebugEnabled()) {
                        dnpContextRx.log().debug("processLakehouseSchemas completed for module={}", moduleName);
                    }
                })
                .doOnError(throwable ->
                        dnpContextRx.log().error("unexpected error while loading Schemas", throwable)
                );
    }

    private Single<Map<String, String>> loadAllSchemasFromRedisToSchemasRepo(RedisClient redisClient,
                                                                             DnpContextRx dnpContextRx) {

        return redisClient.init()
                .doOnError(e -> dnpContextRx.log().error("failed to get tlrediscClient", e))
                .flatMap(tlRedisClient ->
                        getAllLakehouseSchemaIds(tlRedisClient, dnpContextRx.log())
                                .doOnError(e -> dnpContextRx.log().error("failed to get lakehouse schemaids", e))
                                .onErrorReturnItem(Collections.emptyList())
                                .flattenAsObservable(ids -> ids)
                                .flatMapSingle(schemaId ->
                                        getBaseSchemaFromRedisForLakehouse(tlRedisClient, schemaId, dnpContextRx.log())
                                                .doOnError(e -> dnpContextRx.log()
                                                        .error("failed to get schema for id={}", schemaId, e))
                                                .onErrorResumeNext(Single.just(""))
                                                .map(value -> new AbstractMap.SimpleEntry<>(schemaId, value))
                                )
                                .filter(entry -> StringUtils.isNotEmpty(entry.getValue()))
                                .toMap(entry -> LH_SCHEMAS_KEY + "/" + entry.getKey(),
                                        entry -> entry.getValue())
                );
    }

    private Completable insertLakehouseSchemasInRepo(Map<String, String> schemas, Vertx vertx,
                                                     DnpContextRx dnpContextRx, ModuleContext moduleContext) {
        if (dnpContextRx.log().isDebugEnabled()) {
            dnpContextRx.log().debug("insertLakehouseSchemasInRepo: {}", schemas);
        }
        return SchemasRepo.getInstance(vertx, dnpContextRx.log())
                .appendSchemasForApp(moduleContext.getApplicationName(), schemas, moduleContext);
    }

    private Completable createLakehouseDbTables(Vertx vertx, ModuleContext moduleContext,
                                                DnpContextRx dnpContextRx) {
        var schemasList = AwsHub.getInstance(vertx, moduleContext, logger)
                .getSchemaValidator(SchemaType.LAKEHOUSE)
                .getAllSchemas();
        ContextLogger contextLogger = dnpContextRx.log();
        if (dnpContextRx.log().isDebugEnabled()) {
            contextLogger.debug("Schemas for lakehouse size :{}", schemasList.size());
        }

        return createLakehouseClientWithCredentialRefresh(vertx, dnpContextRx.log(), dnpContextRx, LH_ADMIN_USER, true)
                .flatMapCompletable(lakehouseClientRx -> Observable.fromIterable(schemasList)
                        .flatMapCompletable(schema ->
                                checkAndCreateLakehouseDb(lakehouseClientRx, schema, dnpContextRx)
                                        .doOnError(e -> contextLogger.error("checkAndCreateLakehouseDb"
                                                + " failed for id= " +  schema.getSchemaId(), e))
                                        .onErrorReturnItem(false)
                                        .flatMap(dbExists ->
                                                checkAndCreateLakehouseTable(lakehouseClientRx, schema,
                                                        dnpContextRx)
                                                        .doOnError(e -> contextLogger.error(
                                                                "checkAndCreateLakehouseTable fail schema="
                                                                        + schema.getSchemaId(), e))
                                                        .onErrorReturnItem(false))
                                        .doOnSuccess(finalResult -> {
                                            if (dnpContextRx.log().isDebugEnabled()) {
                                                contextLogger.debug(() -> "createLakehouseDbTables Success "
                                                        + "id=" + schema.getSchemaId());
                                            }
                                        })
                                        .ignoreElement()
                        ));
    }

    private Single<Boolean> checkAndCreateLakehouseDb(LakehouseClientRxImpl lakehouseClientRx,
                                                      Schema schema, DnpContextRx dnpContextRx) {
        String dbName = getDbNameFromSchema(schema);
        return lakehouseClientRx.createDatabaseIfNotExist(schema, dbName, new WriteContext())
                .doOnError(e -> dnpContextRx.log().error("create database failed for db" + dbName, e))
                .doOnSuccess(result -> {
                    if (dnpContextRx.log().isDebugEnabled()) {
                        dnpContextRx.log().debug("created database for db :{}", dbName);
                    }
                })
                .onErrorReturnItem(false);
    }

    private Single<Boolean> checkAndCreateLakehouseTable(LakehouseClientRxImpl lakehouseClientRx,
                                                         Schema schema, DnpContextRx dnpContextRx) {
        String tableName = getTableNameFromSchema(schema);
        String dbName = getDbNameFromSchema(schema);

        return lakehouseClientRx.createTableIfNotExists(schema, dbName, tableName, new WriteContext())
                .doOnError(e -> dnpContextRx.log().error("Error while creating lakehouse table :" + tableName
                        + " dbName:" + dbName, e))
                .doOnSuccess(result -> {
                    if (dnpContextRx.log().isDebugEnabled()) {
                        dnpContextRx.log().debug("created table:{} for db :{}", tableName, dbName);
                    }
                })
                .onErrorReturnItem(false);
    }

    private boolean excludeTldbForApp(Headers headers) {
        boolean exclude = getExcludeTldbForApps().contains(headers.event().appName());
        if (exclude) {
            logger.debug("DnpContextRx - app {} found in list of apps to skip worldview client",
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
        AwsHub awsHub = AwsHub.getInstance(vertx, moduleContext, dnpContextRx.log(), dnpContextRx);
        return MemcachedClientRxImpl.getMemcacheClientRx(
                dnpContextRx.log(),
                moduleContext,
                mcDelegate,
                DnpHeaderDataAdapter.from(dnpContextRx.headers().event()),
                awsHub.getSchemaValidator(SchemaType.TLDB),
                WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContextRx.log()),
                dnpContextRx.solution());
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


        if (wvCacheEnabled) {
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
                                    boolean isLinking,
                                    S3ClientOwner s3ClientOwner) {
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
                .withS3ClientOwner(s3ClientOwner)
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContextRx.log(),
                        false));

        return new S3ClientRxFactory(bldr).createClient();
    }

    /**
     * Builds the extensible worldview client for the current DNP context.
     *
     * @param vertx the Vert.x instance
     * @param moduleContext the module context
     * @param tokenClient the auth token client
     * @param redisClient the Redis client
     * @param dnpContextRx the reactive DNP context
     * @param isLinking whether linking is enabled
     * @return the constructed extensible client
     */
    private static ExtensibleClientRx getExtensibleClient(Vertx vertx,
                                                          ModuleContext moduleContext,
                                                          TLAuthzTokenClient tokenClient,
                                                          RedisClient redisClient,
                                                          DnpContextRx dnpContextRx,
                                                          boolean isLinking) {
        ExtensibleClientRxBuilder bldr = new ExtensibleClientRxBuilder();
        bldr.withVertx(vertx)
                .withDnpContextRx(dnpContextRx)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContextRx.headers().event()))
                .withContextLogger(dnpContextRx.log())
                .withSolutionClient(dnpContextRx.solution())
                .withRedisClient(redisClient)
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContextRx.log(),
                        false));

        return bldr.build();
    }

    private TLS3ClientRx getTLS3(Vertx vertx,
                                 ModuleContext moduleContext,
                                 TLAuthzTokenClient tokenClient,
                                 RedisClient redisClient,
                                 S3ClientRxCacheAdapter cacheAdapter,
                                 boolean isLinking,
                                 S3ClientOwner s3ClientOwner,
                                 S3ClientRx s3ClientRx,
                                 ElasticsearchClientRx elasticsearchClientRx) {
        TLS3ClientRxBuilder bldr = new TLS3ClientRxBuilder();
        bldr.withVertx(vertx)
                .withDnpContextRx(this)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(this.headers().event()))
                .withContextLogger(this.log())
                .withPolicyClientRx(this.policy())
                .withMessageClientRx(this.transport().messages())
                .withWvFactGenerationConfig(WvFactGenerationConfig.createFromConfigMap(moduleContext.getConfigMap()))
                .withSolutionClient(this.solution())
                .withRedisClient(redisClient)
                .withEventClientRx(this.transport().events())
                .withCacheAdapter(cacheAdapter)
                .withS3ClientOwner(s3ClientOwner)
                .withElasticsearchClientRx(elasticsearchClientRx)
                .withS3ClientRx(s3ClientRx)
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        this.log(),
                        false));

        return new TLS3ClientRxFactory(elasticsearchClientRx, s3ClientRx, this.log(),bldr).createClient();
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
     * @param dnpContextRx      -dnpContextRx
     * @param isLinking         -isLinking
     * @return An S3 client with no policyClient
     */
    public S3ClientRxImpl getS3NoPolicyClient(Vertx vertx,
                                              ModuleContext moduleContext,
                                              TLAuthzTokenClient tokenClient,
                                              RedisClient redisClient,
                                              DnpContextRx dnpContextRx,
                                              boolean isLinking) {
        SolutionClient solutionClient = new SolutionClient() {
            @Override
            public String id() {
                return StringUtils.EMPTY;
            }

            @Override
            public String id(String serviceId) {
                return StringUtils.EMPTY;
            }
        };

        S3ClientRxBuilder bldr = new S3ClientRxBuilder()
                .withVertx(vertx)
                .withDnpContextRx(dnpContextRx)
                .withModuleContext(moduleContext)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContextRx.headers().event()))
                .withContextLogger(dnpContextRx.log())
                .withMessageClientRx(dnpContextRx.transport().messages())
                .withWvFactGenerationConfig(WvFactGenerationConfig.createFromConfigMap(moduleContext.getConfigMap()))
                .withRedisClient(redisClient)
                .withEventClientRx(dnpContextRx.transport().events())
                .withWvFactGenerationConfig(WvFactGenerationConfig.createFromConfigMap(moduleContext.getConfigMap()))
                .withSolutionClient(solutionClient)
                .withWvAccessControls(WvAccessControls.create(tokenClient,
                        isLinking,
                        moduleContext.getLinkingOff(),
                        dnpContextRx.log(),
                        true));

        return (S3ClientRxImpl) new S3ClientRxFactory(bldr).createClientNoPolicyClient();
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
        return new DnpContextRxImpl(this, logger.createChildLogger()).initClients();
    }

    @Override
    public DnpContextRx createChildContext(String childName) {
        return new DnpContextRxImpl(this, logger.createChildLogger(childName)).initClients();
    }

    @Override
    public ConfigurationClient configuration() {
        return configurationClient;
    }

    @Override
    public DiagnosticClient diag() {
        return diagnosticClient;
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
    public ObserveClient observe() {
        return observeClient;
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

    @Override
    public SynchronizationClientRx synchronization() {
        return synchronizationClient;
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

    private DnpContextRx initClients() {
        ((TransportClientRxImpl) transportClient).initialize(this);
        return this;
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