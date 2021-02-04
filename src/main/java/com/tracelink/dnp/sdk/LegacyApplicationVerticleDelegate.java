package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.ApplicationModule;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.appregister.JavaClassScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.TLEventProcessor;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData.EventHandlerDataBuilder;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.health.check.HealthCheck;
import com.tracelink.dnp.sdk.models.ApplicationModuleData;
import com.tracelink.dnp.sdk.models.ApplicationModuleData.ApplicationModuleDataBuilder;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.TLThreadHelper;
import com.tracelink.dnp.sdk.utils.VerticleHelper;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.RxUtils;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.lang3.BooleanUtils;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

@SuppressWarnings("rawtypes")
final class LegacyApplicationVerticleDelegate extends InternalDelegate {
    private final List<EventHandlerData> eventHandlers = Lists.newArrayList();
    Context startupContext;
    private static final String ENV_MANAGER_APP_NAME = "environment-manager";
    private static final String AUTHZ_MANAGER_APP_NAME = "authorization-manager";

    LegacyApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
        WorldviewClientsCache.getInstance().init(getVertex());
    }

    @Override
    protected ApplicationVerticleType getType() {
        return ApplicationVerticleType.Legacy;
    }

    @Override
    protected Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return JavaApplicationVerticleDelegateHelper
                .loadSchemasToCacheRepo(moduleContext, scanRecords, parent.getRxVertx(), getType(), defaultLogger);
    }

    /**
     * Create a context for the legacy verticle
     *
     * @return Single of waiting context
     */
    public Single<Context> createContext() {

        DnpContextBuilder builder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(parent.getRxVertx())
                .withModuleContext(parent.moduleContext)
                .withVaultKeyLoader(parent.getVaultKeyLoader())
                .withPolicyLoader(parent.getPolicyLoader())
                .withOpaClient(parent.getOpaClient())
                .withLogger(defaultLogger);

        EventUtils eventUtils = new EventUtils(builder);
        if (EnvironmentUtils.isWvEnabled()) {
            return getContextWithWv(eventUtils);
        } else {
            return getContextWithoutWv(eventUtils);
        }
    }

    private Single<Context> getContextWithWv(EventUtils eventUtils) {
        return getModuleContext()
                .flatMapMaybe(moduleContext -> new VerticleHelper(defaultLogger, getVertex(), initialSettings)
                        .getDatabase(moduleContext.getAppName()))
                .flatMap(db -> eventUtils.createClients(initialSettings.getInternalHeader(), db,
                        defaultLogger))
                .map(this::getDefaultContext)
                .toSingle();
    }

    private Single<Context> getContextWithoutWv(EventUtils eventUtils) {
        return getModuleContext()
                .flatMap(context -> {
                    var clients = eventUtils.createClients(initialSettings.getInternalHeader(),
                            defaultLogger);
                    return clients.toSingle()
                            .map(this::getDefaultContext);
                });
    }

    private Context getDefaultContext(Clients clients) {
        return DefaultContext.builder()
                .withClients(clients)
                .withConfiguration(initialSettings.getModuleConfigMap())
                .withEventHeaders(initialSettings.getInternalHeader())
                .withLogger(defaultLogger)
                .withVertx(getVertex())
                .build();
    }

    /**
     * Rx method to start ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    public Completable onStartup() {
        var createContextResult = createContext()
                .doOnSuccess(context -> startupContext = context);

        if (appModuleHolders.size() > 0) {
            return createContextResult
                    .flatMap(this::initialSecretClientRx)
                    .flatMapCompletable(startupContext -> {
                        var appStarters = appModuleHolders.stream()
                                .peek(applicationModuleData -> defaultLogger.info("Starting {}",
                                        applicationModuleData.toString()))
                                .map(ApplicationModuleData.class::cast)
                                .map(ApplicationModuleData::applicationModule)
                                .map(module -> startModule(module)
                                        .doOnError(ex ->
                                                defaultLogger.error("Failed to start Legacy application module", ex)
                                        )
                                        .andThen(Completable.defer(() -> createAndRegisterModuleHealthCheck(
                                                parent.moduleContext)
                                                .doOnError(ex ->
                                                        defaultLogger
                                                                .error("Failed to create or start health check on "
                                                                + getType() + " "
                                                                        + parent.moduleContext.getModuleName(), ex))
                                                .doOnComplete(() -> defaultLogger
                                                        .info("Successfully started health check on "
                                                        + getType() + " " + parent.moduleContext.getModuleName())))))
                                .collect(Collectors.toList());
                        return Completable.merge(appStarters)
                                .andThen(Completable.defer(parent.getPolicyLoader()::initializePolicyMapFromOpa)
                                        .onErrorComplete());
                    })
                    .doOnComplete(() -> defaultLogger.info("Successfully started all Legacy application modules"));
        } else {
            return createContextResult
                    .ignoreElement()
                    .doOnComplete(() -> defaultLogger.info("No Legacy application modules found to start"));
        }
    }

    private Completable createAndRegisterModuleHealthCheck(ModuleContext moduleContext) {

        CircuitBreakerOptions circuitBreakerOptions = new CircuitBreakerOptions();
        circuitBreakerOptions.setMaxFailures(moduleContext.getModuleHealthcheck().getMaxFailures());
        circuitBreakerOptions.setTimeout(moduleContext.getModuleHealthcheck().getTimeout());

        return Completable.fromRunnable(() -> {
            HealthCheck.HealthCheckConfigs<?> configs = new HealthCheck.HealthCheckConfigs<>()
                    .withName(moduleContext.getModuleName())
                    .withId(moduleContext.moduleHash())
                    .withMillisecondsFrequency(moduleContext.getModuleHealthcheck().getMilliSecondFrequency())
                    .withCircuitBreakerOptions(circuitBreakerOptions)
                    .withVertx(VertxUtils.getInstance().getVertx().map(Vertx::getDelegate).orElseThrow());
            LegacyModuleHealthCheck moduleHealthCheck = new LegacyModuleHealthCheck(configs, moduleContext);
            ApplicationHealthCheck.register(moduleHealthCheck);
        });
    }

    private Single<Context> initialSecretClientRx(Context ctx) {
        var builder = DefaultClients.builder();
        var clients = ctx.client();
        var appName = parent.moduleContext.getAppName();

        boolean enableSMClient = Optional.ofNullable(ctx.configuration().get("enableSMClient"))
                .map(p -> BooleanUtils.toBoolean(p.toString())).orElse(false);

        if (enableSMClient
                && !ENV_MANAGER_APP_NAME.equalsIgnoreCase(appName)
                && !AUTHZ_MANAGER_APP_NAME.equalsIgnoreCase(appName)) {
            // Env-Mgr and Authz-Mgr will skip this step and use a different interface
            // because the init process here is supported by a running EM
            var vaultClient = new VaultClient(parent.getRxVertx(), ctx, ctx.configuration(), ctx.log());
            return vaultClient.initialize()
                        .doOnComplete(() -> SMClientRxFactory.setSecretClientRx(vaultClient))
                        .toSingle(() -> {
                            return getDefaultContext(builder
                                        .withAuthzClient(clients.authzClient())
                                        .withAWSClient(clients.awsClient())
                                        .withDatabase(clients.database())
                                        .withEvents(clients.events())
                                        .withSecretClientRx(vaultClient)
                                        .build());
                        });
        } else {
            defaultLogger.warn("skip init smClientRx, "
                    + "applicationName: " + appName + " enableSMClient: " + enableSMClient);
            return Single.just(ctx);
        }


    }

    /**
     * Rx method to stop the ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    public Completable onStop() {

        if (appModuleHolders.size() > 0 && startupContext != null) {
            return Observable.fromIterable(appModuleHolders)
                    .doOnNext(applicationModuleData -> defaultLogger.info("Stopping {}",
                            applicationModuleData.toString()))
                    .map(ApplicationModuleData.class::cast)
                    .map(ApplicationModuleData::applicationModule)
                    .flatMapCompletable(this::stopModule)
                    .doOnError(ex -> defaultLogger.error("Failed to stop Legacy application module", ex))
                    .onErrorComplete()
                    .doOnComplete(() -> {
                        defaultLogger.info("Successfully stopped all ({}) Legacy application modules",
                                appModuleHolders.size());
                        appModuleHolders.clear();
                    });
        }
        return Completable.complete()
                .doOnComplete(() -> defaultLogger.info("No Legacy application modules found to stop"));
    }

    private Completable startModule(ApplicationModule module) {
        return RxUtils.rxBlocking(() -> module.onStart(startupContext), TLThreadHelper.getThreadPoolExecutorService());
    }

    private Completable stopModule(ApplicationModule module) {
        return RxUtils.rxBlocking(() -> module.onFinish(startupContext), TLThreadHelper.getThreadPoolExecutorService());
    }

    /**
     * Rx method to unregister services
     *
     * @return Completable
     */
    @Override
    public Completable rxUnRegisterConsumers() {
        /*
         * Remove the WorldviewClient from WorldviewClientCache,
         * Unregister processors.
         */
        var completableProcessor = eventProcessors.stream()
                .peek(ign -> WorldviewClientsCache.getInstance()
                        .removeWvClientsForApp(parent.moduleContext.getAppName()))
                .map(TLEventProcessor.class::cast)
                .map(tlEventProcessor -> tlEventProcessor.unregister()
                        .doOnError(err -> defaultLogger.error("Error while unregistering handler", err)))
                .collect(Collectors.toList());

        return Completable.merge(completableProcessor)
                .doOnComplete(() -> {
                    defaultLogger.debug("Successfully unregistered ({}) Legacy event processors",
                            eventProcessors.size());
                    eventProcessors.clear();
                })
                .doOnError(ex -> defaultLogger.error("Failed to unregister Legacy event processors", ex))
                .onErrorComplete();
    }

    @Override
    protected Completable registerHandlersAndAppModules(ModuleContext context, TLAppScannerResults scannerResults) {

        String errMsg = "Error While registering {} with {}";

        return registerApplicationModules(context, scannerResults.getAppModules())
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "modules", err))
                .andThen(Completable.defer(() -> registerEventHandlers(context, scannerResults.getEventHandlers())))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "event handlers", err));
    }

    @Override
    Completable startMessagePipelineManager(ModuleContext moduleContext, TLAppScannerResults scannerResults) {
        return Completable.complete();
    }

    private Completable registerApplicationModules(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return Single.just(scanRecords)
                .flatMapCompletable(records -> Observable.fromIterable(records)
                        .map(JavaClassScanRecord.class::cast)
                        .map(JavaClassScanRecord::getAnnotatedClass)
                        .flatMapCompletable(clazz -> convertToAppModule(clazz)
                                .ignoreElement()
                                // Ignore error if module fails to register
                                .onErrorComplete()))
                .doOnComplete(() ->
                        defaultLogger.debug("Registered {} {} Application Modules for module {}",
                                appModuleHolders.size(), getType(), moduleContext.getModuleName()));
    }

    private Completable registerEventHandlers(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return Single.just(scanRecords)
                .flatMapCompletable(records -> Observable.fromIterable(records)
                        .map(JavaClassScanRecord.class::cast)
                        .map(JavaClassScanRecord::getAnnotatedClass)
                        .flatMapSingle(classHandler -> convertToHandlerData(classHandler, moduleContext)
                                .doOnError(err -> defaultLogger.error("Error while registering event: ", err)))
                        .doOnError(err -> defaultLogger.error("Error while registering event: ", err))
                        .flatMapCompletable(this::registerEvent)
                        .doOnError(err -> defaultLogger.error("Error while registering event: ", err))
                        // ignore the error if handlers fail to register
                        .onErrorComplete())
                .doOnError(err -> defaultLogger.error("Some event Handlers did not get registered: ", err))
                .doOnComplete(() -> defaultLogger.debug("Total Legacy Event Handlers registered: {}",
                        eventHandlers.size()));
    }


    private Completable registerEvent(EventHandlerData handlerData) {
        return TLEventProcessor.builder()
                .withVertx(getVertex())
                .withEventHandlerData(handlerData)
                .withModuleConfigMap(initialSettings.getModuleConfigMap())
                .withModuleContext(parent.moduleContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withVaultKeyLoader(parent.getVaultKeyLoader())
                .withOpaClient(parent.getOpaClient())
                .withPolicyLoader(parent.getPolicyLoader())
                .build()
                .doOnSuccess(eventProcessors::add)
                .flatMap(TLEventProcessor::register)
                .doOnError(ex -> defaultLogger.error("failed to register event handler, error: ", ex))
                .doOnSuccess(eventBusHandler ->
                        handlerData.setEventBusHandler((MessageConsumer<String>) eventBusHandler))
                .ignoreElement()
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }

    private Single<EventHandlerDataBuilder> createHandler(Class handler, EventHandlerDataBuilder builder) {
        return Single.fromCallable(() -> handler.getDeclaredConstructor().newInstance())
                .doOnError(err -> defaultLogger.error("The class {} is not a valid event handler",
                        handler.getSimpleName(), err))
                .onErrorResumeNext(ex -> Single.error(new IllegalArgumentException("The class "
                        + handler.getSimpleName() + " is not a valid event handler")))
                .flatMap(instance -> {
                    if (instance instanceof TLEventHandlerReactive) {
                        return Single.fromCallable(() ->
                                builder.withReactiveInstance((TLEventHandlerReactive) instance))
                                .doOnError(err -> defaultLogger.error("The class {} is not a valid event handler",
                                        handler.getSimpleName(), err));
                    } else if (instance instanceof TLEventHandler) {
                        return Single.fromCallable(() -> builder.withSyncInstance((TLEventHandler) instance))
                                .doOnError(err -> defaultLogger.error("The class {} is not a valid event handler",
                                        handler.getSimpleName(), err));
                    } else {
                        defaultLogger.error("The class {} is not a valid event handler", handler.getSimpleName());
                        return Single.error(new IllegalArgumentException("The class "
                                + handler.getSimpleName() + " is not a valid event handler"));
                    }
                })
                .onErrorResumeNext(ex ->
                        Single.error(new IllegalArgumentException("Error creating handler: ", ex)));
    }

    private Single<ApplicationModuleDataBuilder> createApplicationModule(Class clazz,
                                                                         ApplicationModuleDataBuilder builder) {

        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .onErrorResumeNext(ex -> Single.error(new IllegalArgumentException("The class "
                        + clazz.getSimpleName() + " is not a valid application module")))
                .flatMap(instance -> {
                    if (instance instanceof ApplicationModule) {
                        return Single.fromCallable(() ->
                                builder.withApplicationModule((ApplicationModule) instance));
                    } else {
                        return Single.error(new IllegalArgumentException("The class "
                                + clazz.getSimpleName() + " is not a valid app module"
                        ));
                    }
                });
    }

    private Single<EventHandlerDataBuilder> getInputEventFromAnnotation(Class handler,
                                                                        EventHandlerDataBuilder builder) {
        return AnnotationProcessor.getAnnotation(handler, TLHandler.class)
                .toSingle()
                .doOnError(err -> defaultLogger.error("Failed to retrieve annotation for {}:",
                        handler.getSimpleName(), err))
                .map(annotation -> builder.withInputEvent(annotation.input()).withOutputEvent(annotation.output()))
                .doOnError(err -> defaultLogger.error("Failed to set builder for {}:",
                        handler.getSimpleName(), err));
    }

    private Single<EventHandlerData> convertToHandlerData(Class classHandler, ModuleContext moduleContext) {

        return Single.fromCallable(() -> EventHandlerData.builder(getVertex(), defaultLogger))
                .flatMap(builder -> createHandler(classHandler, builder)
                        .flatMap(dataBuilder -> getInputEventFromAnnotation(classHandler, dataBuilder))
                        .map(dataBuilder -> dataBuilder.withModuleContext(moduleContext))
                        .map(dataBuilder -> dataBuilder.withHandler(classHandler))
                        .flatMap(eventHandlerDataBuilder -> Single.fromCallable(eventHandlerDataBuilder::build))
                        .doOnSuccess(eventHandlers::add));
    }

    private Single<ApplicationModuleData> convertToAppModule(Class clazz) {

        return Single.fromCallable(ApplicationModuleData::builder)
                .flatMap(builder -> createApplicationModule(clazz, builder))
                .map(b -> b.withClazz(clazz))
                .flatMap(applicationModuleDataBuilder -> Single.fromCallable(applicationModuleDataBuilder::build))
                .doOnSuccess(appModuleHolders::add);
    }

    class LegacyModuleHealthCheck extends HealthCheck<Void> {
        protected final ModuleContext moduleContext;

        /**
         * @param configs the configurations for this HealthCheck.
         */
        public LegacyModuleHealthCheck(HealthCheckConfigs<?> configs,
                                 ModuleContext moduleContext) {
            super(configs);
            this.moduleContext = moduleContext;
        }

        /**
         * Gets the health check status.
         * @return Json Object containing the health check status information.
         */
        @Override
        public JsonObject getHealthCheckStatus() {
            JsonObject healthStatus = super.getHealthCheckStatus();

            healthStatus.put("manifestId", this.moduleContext.getManifestId());
            healthStatus.put("appversionId", this.moduleContext.getAppversionId());
            healthStatus.put("appName", this.moduleContext.getAppName());
            healthStatus.put("applicationId", this.moduleContext.getApplicationId());
            healthStatus.put("moduleName", this.moduleContext.getModuleName());
            healthStatus.put("moduleType", this.moduleContext.getModuleType());

            return healthStatus;
        }

        @Override
        protected Handler<Promise<Void>> getCheckCommand() {
            return voidPromise -> Completable.complete()
                    .subscribe();
        }
    }
}
