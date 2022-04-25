package com.tracelink.dnp.sdk;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.authzclient.NoOpPublicKeyLoader;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoaderImpl;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.js.rx.JavaScriptClientSourceCache;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.health.check.ElasticsearchHealthCheck;
import com.tracelink.dnp.sdk.health.check.KafkaHealthCheck;
import com.tracelink.dnp.sdk.health.check.OpaHealthCheck;
import com.tracelink.dnp.sdk.health.check.RedisHealthCheck;
import com.tracelink.dnp.sdk.health.check.S3HealthCheck;
import com.tracelink.dnp.sdk.health.check.TldbHealthCheck;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.InitialSettings;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TestInjector;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.sdk.utils.VerticleHelper;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.BackpressureStrategy;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class TLApplicationVerticle extends TLBaseVerticle {
    protected VaultKeyLoader vaultKeyLoader = new NoOpPublicKeyLoader();

    private final List<InternalDelegate> internalDelegates = Collections.synchronizedList(new ArrayList<>());
    private PolicyVerifier policyVerifier;
    private final Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
            memcachedClientDelegateMap = Maps.newConcurrentMap();

    private DnpApplicationVerticleDelegateRx rxDelegate;
    private MPFMessagePipelineManagerRegistry pipelineManagerRegistry = new MPFMessagePipelineManagerRegistry();
    private TLMessageHandlerRegistry messageHandlerRegistry = new TLMessageHandlerRegistry();
    private ContextPoolConductor contextPoolConductor;
    private CircuitBreakerRegistry circuitBreakerRegistry;

    public void setMessageRegistries(MPFMessagePipelineManagerRegistry pipelineManagerRegis,
                                     TLMessageHandlerRegistry messageHandlerRegis) {
        pipelineManagerRegistry = pipelineManagerRegis;
        messageHandlerRegistry = messageHandlerRegis;
    }

    private final AtomicReference<DnpContextRx> dnpContextRxRef = new AtomicReference<>();

    @Override
    protected String getVerticleName() {
        return this.getClass().getName();
    }

    protected Vertx getRxVertx() {
        return vertx;
    }

    protected ContextPoolConductor getContextPoolConductor() {
        return contextPoolConductor;
    }

    protected PolicyVerifier getPolicyVerifier() {
        return policyVerifier;
    }

    public VaultKeyLoader getVaultKeyLoader() {
        return vaultKeyLoader;
    }

    public Map<WVCacheConfigurationSettings, MemcachedClientDelegate> getMemcachedClientDelegateMap() {
        return memcachedClientDelegateMap;
    }

    /**
     * Creates a mpf context reqs carrier to transport clients down to mpf level to use them.
     *
     * @return mpf context reqs carrier
     */
    protected MPFContextReqsCarrier createContextReqsCarrier() {
        return new MPFContextReqsCarrier(
                vaultKeyLoader,
                getPrefixLookupManager(),
                policyVerifier,
                contextPoolConductor::getPoolForHandler);
    }

    /**
     * Getter for pipelineManagerRegistry.
     *
     * @return Value of pipelineManagerRegistry
     */
    public MPFMessagePipelineManagerRegistry getPipelineManagerRegistry() {
        return pipelineManagerRegistry;
    }

    /**
     * Getter for messageHandlerRegistry.
     *
     * @return Value of messageHandlerRegistry
     */
    public TLMessageHandlerRegistry getMessageHandlerRegistry() {
        return messageHandlerRegistry;
    }

    /**
     * Rx method to start ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    protected Completable onStartup() {
        circuitBreakerRegistry = new CircuitBreakerRegistry(moduleContext);
        return Completable.fromAction(() -> JavaScriptClientSourceCache.initializeModule(moduleContext))
                .andThen(Completable.defer(this::startAppHealthChecks))
                .andThen(Observable.fromIterable(internalDelegates).flatMapCompletable(InternalDelegate::onStartup))
                .andThen(Completable.defer(this::sendHealthCheckPeriodically))
                .andThen(Completable.fromAction(() -> baseLogger.info("Application module onStartup complete")));
    }

    /**
     * Rx method to stop the ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    protected Completable onStop() {
        return Observable.fromIterable(internalDelegates)
                .flatMapCompletable(InternalDelegate::onStop)
                .andThen(Completable.fromAction(() -> circuitBreakerRegistry.close()))
                .andThen(Completable.fromAction(() -> JavaScriptClientSourceCache.cleanupModule(moduleContext)))
                .andThen(Completable.fromAction(() -> baseLogger.info("Application module onStop complete")));
    }

    /**
     * Rx method to unregister services
     *
     * @return Completable
     */
    @Override
    public Completable rxUnRegisterConsumers() {
        return Single.just(moduleContext)
                .doOnSuccess(mdCtx -> baseLogger.info("Shutting down app {}, releasing resources ... ",
                        mdCtx.getAppName()))
                //removing schemas
                //TODO remove schemas per module as an enhancement
                // JIRA -> https://tracelink.jira.com/browse/TLNK-14144
//                .peek(mdCtx ->
//                        Try.run(() -> SchemasRepo.getInstance(baseLogger).removeSchemasForApp(mdCtx.getAppName())))
                .doOnSuccess(mdCtx -> baseLogger.info("Application {} successfully removed schemas ... ",
                        mdCtx.getAppName()))
                .flatMapObservable(moduleContext -> Observable.fromIterable(internalDelegates))
                .flatMapCompletable(InternalDelegate::rxUnRegisterConsumers);
    }

    @Override
    public Completable registerConsumers() {
        policyVerifier = new PolicyVerifier(vertx);

        baseLogger.info("Creating ContextPoolConductor");
        contextPoolConductor = new ContextPoolConductor(vertx, moduleContext, baseLogger);

        MessageClientBase.registerUnsafeFactPublishingFunctionsForAdmin(baseLogger, moduleContext, vertx,
                createContextReqsCarrier());

        TitleBanner.logSection(baseLogger, "REGISTER EVENTS/MESSAGES");

        return createDelegatesAndRegisterConsumers()
                .doOnError(err -> baseLogger.error("Failed to register handlers and modules", err))
                .andThen(Completable.fromAction(() -> new VerticleHelper(rxDelegate.defaultLogger,
                        rxDelegate.getVertex(),
                        rxDelegate.initialSettings)));
    }

    @Override
    protected Completable onConfigChange(Map<String, Object> configMap) {
        Completable conductorWork = contextPoolConductor == null
                ? Completable.complete()
                : contextPoolConductor.onConfigChange(configMap);

        Completable configWork = Single.just(internalDelegates)
                .flatMapCompletable(delegates -> Observable.fromIterable(delegates)
                        .flatMapCompletable(delegate -> delegate.onConfigChange(configMap))
                        .onErrorComplete());

        return super.onConfigChange(configMap).andThen(conductorWork).andThen(configWork);
    }

    protected String getBasePackageForEvents() {
        return "";
    }

    protected String getBasePackageForHandlers() {
        return "";
    }

    private Completable createDelegatesAndRegisterConsumers() {

        if (!this.disableRouting) {
            baseLogger.info("Routing is enabled, prefix is: " + moduleContext.getPrefix());
        }

        // Legacy and DnpRx delegates needed for all module types
        baseLogger.info("Creating Delegates");
        baseLogger.info("Creating Rx Delegate");
        rxDelegate = new DnpApplicationVerticleDelegateRx(this);
        this.internalDelegates.add(rxDelegate);

        if (moduleContext.getModuleType() == ModuleType.JAVASCRIPT) {
            // DnpJs delegate only needed for JavaScript modules
            baseLogger.info("Creating JS Delegate");
            this.internalDelegates.add(new DnpApplicationVerticleDelegateJs(this));
        } else {
            // Dnp delegate only needed for Java modules
            baseLogger.info("Creating Non JS Delegate");
            this.internalDelegates.add(new DnpApplicationVerticleDelegate(this));
        }

        TitleBanner.logSection(baseLogger, "SCANNING ANNOTATIONS");
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());

        TLAppScanner appScanner = new TLAppScanner(moduleContext, baseLogger,
                annotationProcessor, getBasePackageForEvents());

        // Scan for annotations, JS, and proxy Handlers
        var scanResultAndDelegates =
                appScanner.performScan()
                        .doOnSuccess(scanResults -> TitleBanner.logSection(baseLogger, scanResults.toString()))
                        .map(results -> internalDelegates.stream()
                                .map(delegate -> Pair.of(delegate,
                                        TLAppScannerResultsHelper.getSubset(results, delegate.getClass())))
                                .collect(Collectors.toList()))
                        .flatMapObservable(Observable::fromIterable);

        // After scanning setup each delegate
        // Then setup secret key and policy loading
        var initializeDelegates =
                scanResultAndDelegates
                        .doOnComplete(() -> TitleBanner.logSection(baseLogger, "SETUP DELEGATES"))
                        .toFlowable(BackpressureStrategy.BUFFER)
                        .parallel()
                        .runOn(Schedulers.io())
                        .flatMap(this::setupDelegate)
                        .sequential()
                        .toList()
                        .flatMap(pairList -> loadAuthzSecretKeyFromVault()
                                .toSingleDefault(pairList));

        return Completable.complete()
                .observeOn(Schedulers.io())
                .andThen(Completable.defer(this::loadSdkSchemasToCacheRepo))
                .andThen(Completable.defer(() -> initializeDelegates
                        .flatMapCompletable(list -> Observable.fromIterable(list)
                                .flatMapCompletable(pair -> Single.just(pair)
                                        .observeOn(Schedulers.io())
                                        .flatMap(this::registerDelegateConsumers)
                                        .ignoreElement()))))
                .andThen(Completable.defer(this::registerDefaultEventHandlers))
                .andThen(Completable.defer(this::logSchemasForApp));
    }

    private Completable loadSdkSchemasToCacheRepo() {
        return copySdkSchemasToTempDir(moduleContext.getAppName())
                .flatMap(this::loadSdkSchemas)
                .flatMapCompletable(moduleCtx -> Completable.fromAction(() ->
                        FileUtils.deleteQuietly(new File(moduleCtx.getDeployedAt()))));
    }

    private Single<ModuleContext> copySdkSchemasToTempDir(String appName) {
        return Single.fromCallable(() -> {
            Path tempDir = Files.createTempDirectory("dnp").toAbsolutePath();
            Path schemasDir = tempDir.resolve("schemas");
            Files.createDirectories(schemasDir);
            ResourceUtils.copyContentsResourceDirectory("/schemas", schemasDir.toString());
            return ModuleContext.builder().withDeployedAt(tempDir.toString()).withAppName(appName).build();
        });
    }

    private Single<ModuleContext> loadSdkSchemas(ModuleContext moduleContext) {
        // Use loadJsSchemasToCacheRepo because schemas have already been extracted to local disk
        return SchemasRepo.getInstance(vertx, baseLogger)
                .loadJsSchemasToCacheRepo(moduleContext)
                .doOnSuccess(schemasForApp ->
                        baseLogger.info("{} schemas loaded for app:{} from SDK",
                                schemasForApp.size(), moduleContext.getAppName()))
                .flatMapSingle(ign -> Single.just(moduleContext))
                .onErrorResumeNext(ex -> Single.just(moduleContext));
    }

    private Completable loadAuthzSecretKeyFromVault() {
        baseLogger.info("Setup secret manager");

        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        TitleBanner.logAlert(baseLogger, "SKIP VAULT INIT ["
                + (propertiesUtils.skipVaultInit() ? "ENABLED" : "DISABLED") + "]");
        if (propertiesUtils.debugVaultInst()) {
            TitleBanner.logAlert(baseLogger, "DEBUG VAULT INST: [ENABLED]");
            this.vaultKeyLoader = TestInjector.getVaultKeyLoader();
            return vaultKeyLoader.reload()
                    .ignoreElement();
        } else if (!propertiesUtils.skipVaultInit()) {
            return rxDelegate.createStartupContext(moduleContext, config)
                    .toSingle()
                    .map(DnpContextRx.class::cast)
                    .doOnSuccess(dnpContextRxRef::set)
                    .map(context -> vaultKeyLoader = new VaultKeyLoaderImpl(vertx, context))
                    .doOnSuccess(ign -> baseLogger.info("Vault Key Loader created"))
                    .flatMap(VaultKeyLoader::initialize)
                    .doOnSuccess(ign -> baseLogger.info("Vault Key Loader initialized"))
                    .doOnError(ex -> baseLogger.error("Failed to initialize Vault Key Loader", ex))
                    .doOnError(ex -> LivenessManager.getInstance()
                            .setAliveStatusFalse("Initializing Secret Client failed"))
                    .ignoreElement();
        } else {
            return rxDelegate.createStartupContext(moduleContext, config)
                    .toSingle()
                    .map(DnpContextRx.class::cast)
                    .doOnSuccess(dnpContextRxRef::set)
                    .map(context -> vaultKeyLoader = new VaultKeyLoaderImpl(vertx, context))
                    .doOnSuccess(ign -> baseLogger.info("Vault Key Loader created"))
                    .doOnError(ex -> baseLogger.error("Failed to initialize Vault Key Loader", ex))
                    .doOnError(ex -> LivenessManager.getInstance()
                            .setAliveStatusFalse("Initializing Secret Client failed"))
                    .ignoreElement();
        }
    }

    private Flowable<Pair<InternalDelegate, TLAppScannerResults>> setupDelegate(
            Pair<InternalDelegate, TLAppScannerResults> pair) {

        return pair.getKey().initialize(moduleContext)
                .flatMapSingle(delegate -> delegate.loadSchemasToCacheRepo(moduleContext, pair.getValue()))
                .map(delegate -> pair);
    }

    private Single<Pair<InternalDelegate, TLAppScannerResults>> registerDelegateConsumers(
            Pair<InternalDelegate, TLAppScannerResults> pair) {

        return pair.getKey().registerConsumers(moduleContext, pair.getValue())
                .toSingleDefault(pair)
                .onErrorResumeNext(ex -> {
                    baseLogger.error("Failed to register consumers", ex);
                    return Single.just(pair);
                })
                .flatMap(p -> p.getKey()
                        .startMessagePipelineManager(moduleContext, p.getValue())
                        .toSingleDefault(p));
    }

    private Completable startAppHealthChecks() {
        ApplicationHealthCheck.init(getVertx(), baseLogger, 1000L);
        if (EnvironmentUtils.isWvEnabled() && !PropertiesUtils.isLocal()) {
            ApplicationHealthCheck.register(new TldbHealthCheck(getVertx(), baseLogger));
        }
        if (MapUtils.getBoolean(moduleContext.getConfigMap(), "enableHandlerEnforcement", false)) {
            ApplicationHealthCheck.register(new OpaHealthCheck(getVertx(), baseLogger));
        }
        if (PropertiesUtils.enableRedisHealthCheck()) {
            ApplicationHealthCheck.register(new RedisHealthCheck(vertx, baseLogger));
        }
        if (MapUtils.getBoolean(moduleContext.getConfigMap(), "enableS3HealthCheck", false)) {
            ApplicationHealthCheck.register(new S3HealthCheck(vertx, baseLogger, dnpContextRxRef.get()));
        }
        if (MapUtils.getBoolean(moduleContext.getConfigMap(), "enableElasticsearchHealthCheck", false)) {
            ApplicationHealthCheck.register(new ElasticsearchHealthCheck(vertx, baseLogger, moduleContext));
        }
        if (pipelineManagerRegistry.getTlMessagePipelineManager().hasMessagePipelines() && PropertiesUtils
                .enableKafkaHealthCheck()) {
            ApplicationHealthCheck.register(new KafkaHealthCheck(vertx, baseLogger));
        }
        return Completable.complete();
    }

    private Completable registerDefaultEventHandlers() {
        TitleBanner.logSection(baseLogger, "REGISTER DEFAULT CRUDQB EVENT HANDLERS");
        var config = JsonObject.of(moduleContext.getConfigMap());
        DefaultEventHandlerRegistrant registrant =
                new DefaultEventHandlerRegistrant(config, internalDelegates, baseLogger);
        return registrant.registerHandlers();
    }

    private Completable logSchemasForApp() {
        TitleBanner.logSection(baseLogger, "APPLICATION SCHEMAS");
        String appName = moduleContext.getAppName();
        return SchemasRepo.getInstance(vertx, baseLogger)
                .getSchemasForApp(appName)
                .map(Map::keySet)
                .doOnSuccess(schemas -> {
                    baseLogger.info("Loaded {} schemas for application '{}'", schemas.size(), appName);
                    schemas.forEach(name -> baseLogger.info("-- Schema name : {}", name));
                })
                .doOnError(ex -> baseLogger.error("Failed to find schemas for application '" + appName + "'", ex))
                .ignoreElement()
                .onErrorComplete();
    }

    private Completable sendHealthCheckPeriodically() {
        PeriodicHealthSender periodicHealthSender = new PeriodicHealthSender(internalDelegates, baseLogger);
        return periodicHealthSender.schedulePeriodicHealthCheck();
    }

    abstract static class InternalDelegate {
        final TLApplicationVerticle parent;
        final ContextLogger defaultLogger;
        InitialSettings initialSettings;
        List<TLApplicationModuleHolder> appModuleHolders = Collections.synchronizedList(new ArrayList<>());
        List<TLEventProcessor> eventProcessors = Collections.synchronizedList(new ArrayList<>());
        List<TLMessageProcessor> messageProcessors = Collections.synchronizedList(new ArrayList<>());
        List<Object> conditions = Collections.synchronizedList(new ArrayList<>());
        List<Object> transitions = Collections.synchronizedList(new ArrayList<>());

        InternalDelegate(TLApplicationVerticle parent) {
            LogLicensePlate logLicensePlate = new LogLicensePlate(parent.baseLogger.getLicensePlate());

            this.parent = parent;
            this.defaultLogger = Utils.createStartUpLogger(this.getClass(),
                    logLicensePlate.generateChildLicensePlate(), parent.moduleContext);
        }

        protected abstract ApplicationVerticleType getType();

        Flowable<InternalDelegate> initialize(ModuleContext moduleContext) {
            return Flowable.just(moduleContext)
                    .doOnEach(ctx -> defaultLogger.info("Initializing delegate " + this.getClass().getSimpleName()))
                    .map(ctx -> new InitialSettings(moduleContext.getConfigMap(), moduleContext))
                    .map(settings -> {
                        if (Objects.isNull(settings.getInternalHeader())) {
                            defaultLogger.error("Failed to create internal header, "
                                            + "missing required configuration settings.  Config={}",
                                    Json.encode(moduleContext.getConfigMap()));
                            throw new IllegalArgumentException("Failed to create internal header");
                        }

                        initialSettings = settings;
                        return this;
                    })
                    .flatMapSingle(ign -> onInitialize().toSingleDefault(this))
                    .doOnError(ex -> defaultLogger.error("Error While generating initial settings for module", ex));
        }

        protected Completable onInitialize() {
            return Completable.complete();
        }

        protected Completable onConfigChange(Map<String, Object> configMap) {
            return Completable.complete();
        }

        Single<InternalDelegate> loadSchemasToCacheRepo(ModuleContext moduleContext,
                                                        TLAppScannerResults scannerResults) {
            TitleBanner.logSection(defaultLogger, "LOAD SCHEMAS FOR APPLICATION");
            return Single.just(scannerResults)
                    .map(TLAppScannerResults::getAppModules)
                    .flatMapCompletable(scanRecords -> loadSchemasToCacheRepo(moduleContext, scanRecords))
                    .toSingleDefault(this);
        }

        protected abstract Completable loadSchemasToCacheRepo(ModuleContext moduleContext,
                                                              List<ScanRecord> scanRecords);

        Completable registerConsumers(ModuleContext moduleContext, TLAppScannerResults scannerResults) {

            return Try.run(() -> {
                if (parent.getBasePackageForEvents().length() == 0
                        && (moduleContext.getJar() == null
                        && moduleContext.getDeployedAt() == null)) {
                    // Local mode doesn't have jar file, so it shouldn't fail
                    if (!parent.isLocal) {
                        throw new IllegalStateException("Jar must be configured: jar is null"
                                + " and deployedAt is null");
                    }
                }
            })
                    .toMaybe()
                    .ignoreElement()
                    .andThen(Completable.defer(() ->
                            registerHandlersAndAppModules(moduleContext, scannerResults)));
        }

        protected abstract Completable registerHandlersAndAppModules(ModuleContext moduleContext,
                                                                     TLAppScannerResults scannerResults);

        protected io.vertx.reactivex.core.Vertx getVertex() {
            return parent.vertx;
        }

        protected Single<ModuleContext> getModuleContext() {
            return Single.just(parent.moduleContext);
        }

        abstract Completable startMessagePipelineManager(ModuleContext moduleContext,
                                                         TLAppScannerResults scannerResults);

        /**
         * This method is implemented by all Application Verticles
         * Includes the logic to start the app
         *
         * @return Completable
         */
        abstract Completable onStartup();

        /**
         * This method is implemented by all Application Verticles
         * Includes the logic to shutdown the app
         *
         * @return Completable
         */
        abstract Completable onStop();

        /**
         * This method is implemented by all Application Verticles
         * Includes the logic to unregister services
         *
         * @return Completable
         */
        abstract Completable rxUnRegisterConsumers();

        /**
         * This method is implemented by delegates to return their Module Health
         *
         * @return List
         */
        abstract List<ModuleHealthCheck> getModuleHealthChecks();
    }
}
