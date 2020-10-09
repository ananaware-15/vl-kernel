package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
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
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericBrowseEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericCreateEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericDeleteEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericQueryEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericReadEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericUpdateEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.healthcheck.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.healthcheck.TldbHealthCheck;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.sdk.utils.InitialSettings;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TestInjector;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.sdk.utils.VerticleHelper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.EventUtils.constructRequestEvent;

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
                .flatMap(list -> Single.merge(list.stream()
                        .map(this::registerDelegateConsumers)
                        .collect(Collectors.toList()))
                        .toList())
                .ignoreElement()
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
                policyLogger, moduleContext.getAppName(), opaClient);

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

    private Completable startHealthChecks() {
        ApplicationHealthCheck.init(getVertx(), 1000L);
        if (EnvironmentUtils.isWvEnabled() && !PropertiesUtils.isLocal()) {
            ApplicationHealthCheck.register(new TldbHealthCheck(getVertx(), baseLogger));
        }
        return Completable.complete();
    }

    private Completable registerDefaultEventHandlers() {
        var config = JsonObject.of(moduleContext.getConfigMap());
        return Maybe.just(new RegisterDefaultEventHandlersHelper(config, internalDelegates))
                .flatMap(this::findDelegateRx)
                .flatMap(this::collectDataObjects)
                .flatMap(this::collectEvents)
                .flatMapCompletable(this::registerMissingEventHandlers);
    }

    private Maybe<RegisterDefaultEventHandlersHelper> findDelegateRx(RegisterDefaultEventHandlersHelper helper) {
        return Maybe.fromCallable(() -> helper.getDelegates().stream()
                .filter(delegate -> delegate instanceof DnpApplicationVerticleDelegateRx)
                .findFirst()
                .map(DnpApplicationVerticleDelegateRx.class::cast))
                .filter(Optional::isPresent)
                .map(Optional::get)
                .doOnSuccess(helper::setDelegateRx)
                .map(x -> helper);
    }

    private Maybe<RegisterDefaultEventHandlersHelper> collectDataObjects(RegisterDefaultEventHandlersHelper helper) {
        return Maybe.fromCallable(() -> helper.getDelegates().stream()
                .map(delegate -> delegate.appModuleHolders)
                .flatMap(Collection::stream)
                .map(TLApplicationModuleHolder::dataObjects)
                .flatMap(Collection::stream)
                .collect(Collectors.toList()))
                .doOnSuccess(helper::setDataObjects)
                .map(x -> helper);
    }

    private Maybe<RegisterDefaultEventHandlersHelper> collectEvents(RegisterDefaultEventHandlersHelper helper) {
        return Maybe.fromCallable(() -> helper.getDelegates().stream()
                .map(delegate -> delegate.eventProcessors)
                .flatMap(Collection::stream)
                .map(TLEventProcessor::getInput)
                .collect(Collectors.toList()))
                .doOnSuccess(helper::setExistingEvents)
                .map(x -> helper);
    }

    private Completable registerMissingEventHandlers(RegisterDefaultEventHandlersHelper helper) {
        return Single.just(helper)
                .map(RegisterDefaultEventHandlersHelper::getDataObjects)
                .flatMapCompletable(dataObjs -> Observable.fromIterable(dataObjs)
                        .flatMapCompletable(dataObj -> findMissingEventHandlers(dataObj, helper.getExistingEvents())
                                .flatMapCompletable(events -> registerEventHandlers(helper, dataObj, events))));
    }

    private Maybe<List<DataObjectEventType>> findMissingEventHandlers(String dataObject, List<String> existing) {
        return Maybe.fromCallable(() -> {
            List<String> dataObjectEvents = Arrays.stream(DataObjectEventType.values())
                    .map(et -> constructRequestEvent(dataObject, et))
                    .filter(StringUtils::isNotEmpty)
                    .collect(Collectors.toList());

            return ListUtils.subtract(dataObjectEvents, existing);
        }).filter(CollectionUtils::isNotEmpty).map(this::mapEventNameToType);
    }

    private List<DataObjectEventType> mapEventNameToType(List<String> eventNames) {
        return eventNames.stream()
                .map(name ->
                        Try.of(() -> {
                            String[] parts = name.split(":");
                            String verb = parts[1].split("-")[0];
                            return DataObjectEventType.valueOf(verb.toUpperCase());
                        }).getOrElseGet(ex -> null))
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    private Completable registerEventHandlers(RegisterDefaultEventHandlersHelper helper,
                                              String dataObject,
                                              List<DataObjectEventType> events) {

        var delegateRx = helper.getDelegateRx();
        var config = helper.getConfig();
        return Single.just(events)
                .flatMapCompletable(eventTypes -> Observable.fromIterable(eventTypes)
                        .flatMapCompletable(event -> registerEventHandler(delegateRx, config, dataObject, event)));
    }

    private Completable registerEventHandler(DnpApplicationVerticleDelegateRx delegateRx,
                                             JsonObject config,
                                             String dataObject,
                                             DataObjectEventType eventType) {

        return Maybe.fromCallable(() -> {
            GenericEventHandlerRx handler = null;
            switch (eventType) {
                case CREATE:
                    handler = new GenericCreateEventHandlerRx(dataObject);
                    break;

                case READ:
                    handler = new GenericReadEventHandlerRx(dataObject);
                    break;

                case UPDATE:
                    handler = new GenericUpdateEventHandlerRx(dataObject);
                    break;

                case DELETE:
                    handler = new GenericDeleteEventHandlerRx(dataObject);
                    break;

                case QUERY:
                    handler = new GenericQueryEventHandlerRx(dataObject);
                    break;

                case BROWSE:
                    handler = new GenericBrowseEventHandlerRx(dataObject);
                    break;

                default:
                    break;
            }

            return handler;
        }).flatMapCompletable(handler -> delegateRx.createAndRegisterGenericEventProcessor(handler, config));
    }

    private static class RegisterDefaultEventHandlersHelper {
        private final JsonObject config;
        private final List<InternalDelegate> delegates;
        private DnpApplicationVerticleDelegateRx delegateRx;
        private List<String> dataObjects;
        private List<String> existingEvents;

        RegisterDefaultEventHandlersHelper(JsonObject config, List<InternalDelegate> delegates) {
            this.config = config;
            this.delegates = delegates;
        }

        private JsonObject getConfig() {
            return config;
        }

        private List<InternalDelegate> getDelegates() {
            return delegates;
        }

        private DnpApplicationVerticleDelegateRx getDelegateRx() {
            return delegateRx;
        }

        private void setDelegateRx(DnpApplicationVerticleDelegateRx delegateRx) {
            this.delegateRx = delegateRx;
        }

        private List<String> getDataObjects() {
            return dataObjects;
        }

        private void setDataObjects(List<String> dataObjects) {
            this.dataObjects = dataObjects;
        }

        private List<String> getExistingEvents() {
            return existingEvents;
        }

        private void setExistingEvents(List<String> existingEvents) {
            this.existingEvents = existingEvents;
        }
    }

    abstract static class InternalDelegate {
        final TLApplicationVerticle parent;
        final ContextLogger defaultLogger;
        InitialSettings initialSettings;
        List<TLApplicationModuleHolder> appModuleHolders = Lists.newArrayList();
        List<TLEventProcessor> eventProcessors = Lists.newArrayList();
        List<TLMessageProcessor> messageProcessors = Lists.newArrayList();

        enum Type {
            Legacy,
            Dnp,
            DnpRx,
            DnpJs
        }

        InternalDelegate(TLApplicationVerticle parent) {
            LogLicensePlate logLicensePlate = new LogLicensePlate(parent.baseLogger.getLicensePlate());

            this.parent = parent;
            this.defaultLogger = Utils.createLogger(
                    Utils.STARTUP_DATASPACE, Utils.STARTUP_EVENTNAME, Utils.STARTUP_OWNERID,
                    this.getClass(), logLicensePlate.generateChildLicensePlate(), parent.moduleContext);
        }

        protected abstract Type getType();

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

        protected void onConfigChange(Map<String, Object> configMap) {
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
