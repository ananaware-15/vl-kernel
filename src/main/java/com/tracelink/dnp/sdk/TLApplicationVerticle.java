package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.annotations.ScanResultHelper;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.healthcheck.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.healthcheck.TldbHealthCheck;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.InitialSettings;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TestInjector;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.sdk.utils.VerticleHelper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

@SuppressWarnings("rawtypes")
public class TLApplicationVerticle extends TLBaseVerticle {
    private LegacyApplicationVerticleDelegate legacyDelegate;
    private final List<InternalDelegate> internalDelegates = Lists.newArrayList();
    protected VaultKeyLoader vaultKeyLoader = null;
    private TLOpaClient opaClient;
    private TLPolicyLoader policyLoader;
    private final Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
            memcachedClientDelegateMap = Maps.newConcurrentMap();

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
     * Rx method to start ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    protected Completable onStartup() {

        return Observable.fromIterable(internalDelegates).flatMapCompletable(InternalDelegate::onStartup)
                .andThen(Completable.defer(this::initializePolicyClient))
                .andThen(Completable.defer(this::startHealthChecks))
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
    protected void onConfigChange(Map<String, Object> configMap) {
        super.onConfigChange(configMap);
        internalDelegates.forEach(delegate -> delegate.onConfigChange(configMap));
    }

    protected String getBasePackageForEvents() {
        return "";
    }

    protected String getBasePackageForHandlers() {
        return "";
    }

    private Observable<Pair<InternalDelegate, ScanResultHelper>> setupDelegate(Pair<InternalDelegate,
            ScanResultHelper> pair) {

        return pair.getKey().initialize(moduleContext)
                .flatMap(delegate -> delegate.loadSchemasToCacheRepo(moduleContext, pair.getValue()))
                .map(delegate -> pair)
                .toObservable();
    }

    private Single<Pair<InternalDelegate, ScanResultHelper>> processConsumer(Pair<InternalDelegate,
            ScanResultHelper> pair) {

        return pair.getKey().registerConsumers(moduleContext, pair.getValue())
                .toSingleDefault(pair)
                .onErrorResumeNext(ex -> {
                    baseLogger.error("failed to register consumers", ex);
                    return Single.just(pair);
                })
                .flatMap(p -> p.getKey()
                                .startMessagePipelineManager(moduleContext, p.getValue())
                                .toSingleDefault(p));
    }

    private Completable createDelegatesAndRegisterConsumers() {
        baseLogger.info(StringUtils.join("Module Context Formed For Module: ", moduleContext.getModuleName(),
                ", applicationName: ", moduleContext.getAppName(),
                ", applicationId: ", moduleContext.getApplicationId(),
                ", manifestIds: ", moduleContext.getManifestIds(),
                ", appversionIds: ", moduleContext.getAppversionIds(),
                ", deploymentName: ", moduleContext.getDeploymentName()));
        if (!this.disableRouting) {
            baseLogger.info("Routing is enabled, prefix is: " + moduleContext.getPrefix());
        }

        legacyDelegate = new LegacyApplicationVerticleDelegate(this);
        this.internalDelegates.add(legacyDelegate);
        this.internalDelegates.add(new DnpApplicationVerticleDelegate(this));
        this.internalDelegates.add(new DnpApplicationVerticleDelegateRx(this));

        if (Files.exists(Paths.get(JsUtils.JS_DIRECTORY))) {
            this.internalDelegates.add(new DnpApplicationVerticleDelegateJs(this));
        } else {
            baseLogger.debug(
                    "The directory {} does not exist. Therefore no JavaScript modules or handlers will be loaded.",
                    JsUtils.JS_DIRECTORY);
        }

        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());

        JavaAnnotationScanner javaAnnotationScanner =
                new JavaAnnotationScanner(getBasePackageForHandlers(), baseLogger);
        Single<ScanResultHelper> scanResultHelperSingle =
                javaAnnotationScanner.scanForAnnotations(vertx, moduleContext, annotationProcessor);

        var scanResultAndDelegates = scanResultHelperSingle
                    .map(result -> internalDelegates.stream()
                            .map(delegate -> Pair.of(delegate, result))
                            .collect(Collectors.toList())
                    )
                    .flatMapObservable(Observable::fromIterable);

        var initializeDelegates = scanResultAndDelegates
                .flatMap(this::setupDelegate)
                .toList()
                .flatMap(pair -> loadAuthzSecretKeyFromVault()
                        .andThen(Completable.defer(this::createPolicyLoader))
                        .toSingleDefault(pair));

        return initializeDelegates
                .flatMap(list -> Single.merge(list.stream()
                        .map(this::processConsumer)
                        .collect(Collectors.toList()))
                        .toList())
                .ignoreElement();
    }

    private Completable createPolicyLoader() {
        ContextLogger policyLogger = Utils.createLogger(
                Utils.STARTUP_DATASPACE, "authorization-manager:policy", Utils.STARTUP_OWNERID,
                getClass(), null, moduleContext);

        this.policyLoader = TLPolicyLoader.create(vertx,
                OpaConfigurationConstants.OPA_CLIENT_PORT, moduleContext.getApplicationId(),
                legacyDelegate.initialSettings.getPolicyLoaderIntervalMs(),
                policyLogger, moduleContext.getAppName(), opaClient);

        return Completable.complete();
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

    private Completable startHealthChecks() {
        ApplicationHealthCheck.init(getVertx(), 1000L);
        if (EnvironmentUtils.isWvEnabled() && !PropertiesUtils.isLocal()) {
            ApplicationHealthCheck.register(new TldbHealthCheck(getVertx(), baseLogger));
        }
        return Completable.complete();
    }

    abstract static class InternalDelegate {
        final TLApplicationVerticle parent;
        final ContextLogger defaultLogger;
        InitialSettings initialSettings;

        InternalDelegate(TLApplicationVerticle parent) {
            LogLicensePlate logLicensePlate = new LogLicensePlate(parent.baseLogger.getLicensePlate());

            this.parent = parent;
            this.defaultLogger = Utils.createLogger(
                    Utils.STARTUP_DATASPACE, Utils.STARTUP_EVENTNAME, Utils.STARTUP_OWNERID,
                    this.getClass(), logLicensePlate.generateChildLicensePlate(), parent.moduleContext);
        }

        /**
         * Method to register consumers
         */
        Completable registerConsumers(ModuleContext moduleContext, ScanResultHelper scanResultHelper) {

            defaultLogger.info("IS DEBUG ENABLED {}, IS INFO ENABLED {}, IS ERROR ENABLED {}, IS WARN ENABLED {},"
                            + " IS TRACE ENABLED {} ", parent.baseLogger.isDebugEnabled(),
                    parent.baseLogger.isInfoEnabled(), parent.baseLogger.isErrorEnabled(),
                    parent.baseLogger.isWarnEnabled(), parent.baseLogger.isTraceEnabled());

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
                            registerHandlersAndAppModules(moduleContext, scanResultHelper)));
        }

        protected void onConfigChange(Map<String, Object> configMap) {
        }

        protected Single<InternalDelegate> initialize(ModuleContext moduleContext) {
            return Try.of(() -> {
                defaultLogger.info("Initializing delegate " + this.getClass().getName());
                initialSettings = new InitialSettings(moduleContext.getConfigMap(), moduleContext);
                if (Objects.isNull(initialSettings.getInternalHeader())) {
                    defaultLogger.error("Failed to create internal header, "
                                    + "missing required configuration settings.  Config={}",
                            Json.encode(moduleContext.getConfigMap()));
                    throw new IllegalArgumentException("Failed to create internal header");
                }
                return initialSettings;
            }).onFailure(err -> defaultLogger.error("Error While generating initial settings for module", err))
                    .map(x -> this)
                    .toSingle();
        }

        private Single<InternalDelegate> loadSchemasToCacheRepo(ModuleContext moduleContext,
                                                                ScanResultHelper scanResultHelper) {
            return Completable.fromAction(() ->
                    defaultLogger.info("Loading schemas for " + this.getClass().getName()))
                    .toSingleDefault(scanResultHelper.getModulesMap()
                            .getOrDefault(this.getClass(), Lists.newArrayList()))
                    .flatMapCompletable(moduleClasses -> loadSchemasToCacheRepo(moduleContext, moduleClasses))
                    .toSingleDefault(this);
        }

        abstract Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<Class> classes);

        abstract Completable registerHandlersAndAppModules(ModuleContext moduleContext,
                                                           ScanResultHelper scanResultHelper);

        abstract Completable startMessagePipelineManager(ModuleContext moduleContext,
                                                         ScanResultHelper scanResultHelper);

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

        io.vertx.reactivex.core.Vertx getVertex() {
            return parent.vertx;
        }

        Single<ModuleContext> getModuleContext() {
            return Single.just(parent.moduleContext);
        }
    }
}
