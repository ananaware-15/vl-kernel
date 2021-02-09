package com.tracelink.dnp.sdk;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.health.check.TldbHealthCheck;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLActivityHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLNotificationHandlersRepo;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.InitialSettings;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.Schedulers;
import com.tracelink.dnp.sdk.utils.TestInjector;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.sdk.utils.VerticleHelper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class TLApplicationVerticle extends TLBaseVerticle {
    private LegacyApplicationVerticleDelegate legacyDelegate;
    private final List<InternalDelegate> internalDelegates = Collections.synchronizedList(new ArrayList<>());
    protected VaultKeyLoader vaultKeyLoader = null;
    private TLOpaClient opaClient;
    private TLPolicyLoader policyLoader;
    private final Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
            memcachedClientDelegateMap = Maps.newConcurrentMap();

    private MPFMessagePipelineManagerRegistry pipelineManagerRegistry = new MPFMessagePipelineManagerRegistry();
    private TLMessageHandlerRegistry messageHandlerRegistry = new TLMessageHandlerRegistry();

    public void setMessageRegistries(MPFMessagePipelineManagerRegistry pipelineManagerRegis,
                                     TLMessageHandlerRegistry messageHandlerRegis) {
        pipelineManagerRegistry = pipelineManagerRegis;
        messageHandlerRegistry = messageHandlerRegis;
    }

    @Override
    protected String getVerticleName() {
        return this.getClass().getName();
    }

    protected Vertx getRxVertx() {
        return vertx;
    }

    public VaultKeyLoader getVaultKeyLoader() {
        return vaultKeyLoader;
    }

    public TLOpaClient getOpaClient() {
        return opaClient;
    }

    public TLPolicyLoader getPolicyLoader() {
        return policyLoader;
    }

    public Map<WVCacheConfigurationSettings, MemcachedClientDelegate> getMemcachedClientDelegateMap() {
        return memcachedClientDelegateMap;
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
        return Completable.defer(this::startAppHealthChecks)
                .andThen(Observable.fromIterable(internalDelegates).flatMapCompletable(InternalDelegate::onStartup))
                .andThen(Completable.defer(this::initializePolicyClient))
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
        opaClient = new TLOpaClient(vertx);
        opaClient.init();

        return createDelegatesAndRegisterConsumers()
                .doOnError(err -> baseLogger.error("Failed to register handlers and modules", err))
                .andThen(Completable.fromAction(() -> new VerticleHelper(legacyDelegate.defaultLogger,
                        legacyDelegate.getVertex(),
                        legacyDelegate.initialSettings)));
    }

    @Override
    protected Completable onConfigChange(Map<String, Object> configMap) {
        Completable configWork = Single.just(internalDelegates)
                .flatMapCompletable(delegates -> Observable.fromIterable(delegates)
                        .flatMapCompletable(delegate -> delegate.onConfigChange(configMap))
                        .onErrorComplete());

        return super.onConfigChange(configMap).andThen(configWork);
    }

    protected String getBasePackageForEvents() {
        return "";
    }

    protected String getBasePackageForHandlers() {
        return "";
    }

    private Completable createDelegatesAndRegisterConsumers() {
        baseLogger.info(StringUtils.join("Module Context Formed For Module: ", moduleContext.getModuleName(),
                ", applicationName: ", moduleContext.getAppName(),
                ", applicationId: ", moduleContext.getApplicationId(),
                ", manifestId: ", moduleContext.getManifestId(),
                ", appversionId: ", moduleContext.getAppversionId(),
                ", deploymentName: ", moduleContext.getDeploymentName()));
        if (!this.disableRouting) {
            baseLogger.info("Routing is enabled, prefix is: " + moduleContext.getPrefix());
        }

        // Legacy and DnpRx delegates needed for all module types
        legacyDelegate = new LegacyApplicationVerticleDelegate(this);
        this.internalDelegates.add(legacyDelegate);
        this.internalDelegates.add(new DnpApplicationVerticleDelegateRx(this));

        if (moduleContext.getModuleType() == ModuleType.JAVASCRIPT) {
            // DnpJs delegate only needed for JavaScript modules
            this.internalDelegates.add(new DnpApplicationVerticleDelegateJs(this));
        } else {
            // Dnp delegate only needed for Java modules
            this.internalDelegates.add(new DnpApplicationVerticleDelegate(this));
        }

        AnnotationProcessor annotationProcessor =
                new AnnotationProcessor(this.getClass().getClassLoader(), moduleContext);
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());

        TLAppScanner appScanner =
                new TLAppScanner(vertx, moduleContext, annotationProcessor, getBasePackageForEvents(), baseLogger);

        var scanResultAndDelegates =
                appScanner.performScan()
                        .map(results -> internalDelegates.stream()
                                .map(delegate -> Pair.of(delegate,
                                        TLAppScannerResultsHelper.getSubset(results, delegate.getClass())))
                                .collect(Collectors.toList()))
                        .flatMapObservable(Observable::fromIterable);

        var initializeDelegates =
                scanResultAndDelegates.flatMap(this::setupDelegate)
                        .toList()
                        .flatMap(pairList -> loadAuthzSecretKeyFromVault()
                                .andThen(Completable.defer(this::createPolicyLoader))
                                .toSingleDefault(pairList));

        return initializeDelegates
                .flatMapCompletable(list -> Observable.fromIterable(list)
                        .flatMapCompletable(pair -> Single.just(pair)
                                .observeOn(Schedulers.get(moduleContext).io())
                                .flatMap(this::registerDelegateConsumers)
                                .ignoreElement()))
                .andThen(Completable.defer(this::registerDefaultEventHandlers));
    }

    private Completable loadAuthzSecretKeyFromVault() {
        if (vaultKeyLoader != null) {
            return Completable.complete();
        }

        if (propertiesUtils.debugVaultInst()) {
            this.vaultKeyLoader = TestInjector.getVaultKeyLoader();
            return vaultKeyLoader.loadSecretFromVault()
                    .ignoreElement();
        } else if (!propertiesUtils.skipVaultInit()) {
            return legacyDelegate.createContext()
                    .map(context -> vaultKeyLoader = new VaultKeyLoader(vertx, context))
                    .flatMap(VaultKeyLoader::initialize)
                    .flatMap(s -> vaultKeyLoader.loadSecretFromVault())
                    .ignoreElement();
        } else {
            return legacyDelegate.createContext()
                    .map(context -> vaultKeyLoader = new VaultKeyLoader(vertx, context))
                    .ignoreElement();
        }
    }

    private Completable createPolicyLoader() {
        ContextLogger policyLogger = Utils.createLogger(
                Utils.STARTUP_DATASPACE, "authorization-manager:policy", Utils.STARTUP_OWNERID,
                getClass(), null, moduleContext);

        this.policyLoader = TLPolicyLoader.create(vertx,
                OpaConfigurationConstants.OPA_CLIENT_PORT, moduleContext.getApplicationId(),
                legacyDelegate.initialSettings.getPolicyLoaderIntervalMs(),
                policyLogger, moduleContext.getAppName(), opaClient, moduleContext);

        return Completable.complete();
    }

    private Observable<Pair<InternalDelegate, TLAppScannerResults>> setupDelegate(
            Pair<InternalDelegate, TLAppScannerResults> pair) {

        return pair.getKey().initialize(moduleContext)
                .flatMap(delegate -> delegate.loadSchemasToCacheRepo(moduleContext, pair.getValue()))
                .map(delegate -> pair)
                .toObservable();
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

    /**
     * Note that at the moment only the legacy delegate can initialize the PolicyLoader
     * since it relies on the legacy context
     */
    private Completable initializePolicyClient() {
        if (legacyDelegate.initialSettings.getEnableAuthz()) {
            return Objects.requireNonNull(policyLoader)
                    .startPolicyLoading(legacyDelegate.startupContext);
        } else {
            return Completable.complete();
        }
    }

    private Completable startAppHealthChecks() {
        ApplicationHealthCheck.init(getVertx(), 1000L);
        if (EnvironmentUtils.isWvEnabled() && !PropertiesUtils.isLocal()) {
            ApplicationHealthCheck.register(new TldbHealthCheck(getVertx(), baseLogger));
        }
        return Completable.complete();
    }

    private Completable registerDefaultEventHandlers() {
        var config = JsonObject.of(moduleContext.getConfigMap());
        DefaultEventHandlerRegistrant registrant =
                new DefaultEventHandlerRegistrant(config, internalDelegates, baseLogger);
        return registrant.registerHandlers();
    }

    abstract static class InternalDelegate {
        final TLApplicationVerticle parent;
        final ContextLogger defaultLogger;
        InitialSettings initialSettings;
        List<TLApplicationModuleHolder> appModuleHolders = Collections.synchronizedList(new ArrayList<>());
        List<TLEventProcessor> eventProcessors = Collections.synchronizedList(new ArrayList<>());
        List<TLMessageProcessor> messageProcessors = Collections.synchronizedList(new ArrayList<>());

        InternalDelegate(TLApplicationVerticle parent) {
            LogLicensePlate logLicensePlate = new LogLicensePlate(parent.baseLogger.getLicensePlate());

            this.parent = parent;
            this.defaultLogger = Utils.createLogger(
                    Utils.STARTUP_DATASPACE, Utils.STARTUP_EVENTNAME, Utils.STARTUP_OWNERID,
                    this.getClass(), logLicensePlate.generateChildLicensePlate(), parent.moduleContext);
        }

        protected abstract ApplicationVerticleType getType();

        Single<InternalDelegate> initialize(ModuleContext moduleContext) {
            return Single.just(moduleContext)
                    .doOnSuccess(ctx -> defaultLogger.info("Initializing delegate " + this.getClass().getName()))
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
                    .doOnError(ex -> defaultLogger.error("Error While generating initial settings for module", ex));
        }

        protected Completable onConfigChange(Map<String, Object> configMap) {
            return Completable.complete();
        }

        Single<InternalDelegate> loadSchemasToCacheRepo(ModuleContext moduleContext,
                                                        TLAppScannerResults scannerResults) {
            return Single.just(scannerResults)
                    .doOnSuccess(res -> defaultLogger.info("Loading schemas for " + this.getClass().getName()))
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
    }
}
