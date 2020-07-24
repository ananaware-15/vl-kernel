package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.conditions.TLConditionEventHandler;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.mpf.repo.TLActivityHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLNotificationHandlersRepo;
import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.parser.JsonObject;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.commons.collections4.CollectionUtils;

abstract class DnpBaseApplicationVerticleDelegate extends InternalDelegate {
    TLContext startupContext;
    private List<TLApplicationModuleHolder> appModuleHolders = Lists.newArrayList();
    private List<TLEventProcessor> eventProcessors = Lists.newArrayList();
    private List<TLMessageProcessor> messageProcessors = Lists.newArrayList();
    private TLDecidersRepo decidersRepo = TLDecidersRepo.getInstance();
    private TLActivityHandlersRepo activityHandlersRepo = TLActivityHandlersRepo.getInstance();
    private TLNotificationHandlersRepo notificationHandlersRepo = TLNotificationHandlersRepo.getInstance();


    enum Type {
        Dnp,
        DnpRx
    }

    DnpBaseApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
    }

    protected abstract Type getType();

    protected abstract TLContext createStartupContext(ModuleContext moduleContext,
                                                      JsonObject configMapAsJsonObject);

    HeadersInternalRequestHeaderV2 createStartupHeaders(ModuleContext moduleContext,
                                                        JsonObject configMapAsJsonObject) {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withDataspace(configMapAsJsonObject.getString("initialInternalDataSpace"));
        headers.getContext()
                .withAppName(moduleContext.getAppName())
                .withOwnerId(configMapAsJsonObject.getString("initialOwner"))
                .withAuthzToken("");
        return headers;
    }

    /**
     * Method to register event handlers, message handlers and start application module
     *
     * @param moduleContext    - module context
     * @param scanResultHelper - scan result that carry event handlers, message handlers and application modules
     * @return Completable
     */
    @Override
    Completable registerHandlersAndAppModules(ModuleContext moduleContext, ScanResultHelper scanResultHelper) {
        JsonObject configMapAsJsonObject = JsonObject.of(moduleContext.getConfigMap());

        List<Class> eventHandlersClasses = scanResultHelper.getEventHandlersMap()
                .getOrDefault(this.getClass(), new ArrayList<>());
        List<Class> modulesClasses = scanResultHelper.getModulesMap()
                .getOrDefault(this.getClass(), new ArrayList<>());
        List<Class> messageHandlersClasses = scanResultHelper.getMessageHandlersMap()
                .getOrDefault(this.getClass(), new ArrayList<>());
        CommonEventHandlerHelper commonEventHelper = getCommonEventHelper(scanResultHelper);

        String errMsg = "Error While registering {} with {}";

        return Single.fromCallable(() -> createStartupContext(moduleContext, configMapAsJsonObject))
                .doOnSuccess(context -> startupContext = context)
                .doOnError(err -> defaultLogger.error("fail to build startupContext"))
                .flatMapCompletable(processor -> registerEventHandlers(configMapAsJsonObject, eventHandlersClasses))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "event handlers", err))
                //register common event handlers
                .andThen(registerCommonEventHandlers(configMapAsJsonObject, commonEventHelper))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "common event handlers", err))
                .andThen(registerApplicationModules(moduleContext, modulesClasses))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "modules", err))
                .andThen(registerMessageHandlers(configMapAsJsonObject, messageHandlersClasses))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "message handlers", err));
    }

    private Completable registerEventHandlers(JsonObject configMapAsJsonObject,
                                              List<Class> handlersClasses) {
        return Single.just(handlersClasses)
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(classHandler ->
                                createAndRegisterProcessor(classHandler, configMapAsJsonObject)
                                        // ignore the error if handlers fail to register
                                        .onErrorComplete()))
                .doOnComplete(() -> defaultLogger.debug("Total {} Event Handlers registered: {}",
                        getType(), eventProcessors.size()));
    }

    private Completable registerCommonEventHandlers(JsonObject configMapAsJsonObject,
                                                    CommonEventHandlerHelper commonHelper) {
        //TODO Use COMMON_EVENT_HANDLERS to iterate and decide which handlers need to be established this way TLNK-16950
        if (!commonHelper.getConditions().isEmpty()) {
            return createConditionProcessor(configMapAsJsonObject, commonHelper)
                    .flatMapCompletable(processor -> processor.register(startupContext))
                    .doOnError(ex -> defaultLogger.error("failed to register " + getType()
                            + " event handler, error: ", ex))
                    // ignore error if handler fails to register, we want to keep proceeding
                    .onErrorComplete();
        } else {
            return Completable.complete();
        }
    }

    /**
     * Creates a processor for Condition handlers.
     *
     * @param configMapAsJsonObject map of config
     * @param helper                Common Event Handler Helper
     * @return Event Processor
     */
    private Single<TLEventProcessor> createConditionProcessor(JsonObject configMapAsJsonObject,
                                                              CommonEventHandlerHelper helper) {
        return Single.fromCallable(() -> new TLConditionEventHandler(helper.getConditions()))
                .map(DnpEventHandlerRx.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "This not a valid event handler", ex))
                .flatMap(handler ->
                        new DnpEventProcessorBuilder()
                                .withEventHandler(handler)
                                .withVertx(getVertex())
                                .withModuleConfig(configMapAsJsonObject)
                                .withModuleContext(parent.moduleContext)
                                .withThreadPool(TLBaseVerticle.threadPool)
                                .withLicensePlate(defaultLogger.getLicensePlate())
                                .buildRx(parent.moduleContext.getPrefix()));


    }

    private Completable createAndRegisterProcessor(Class clazz, JsonObject configMapAsJsonObject) {
        return createProcessor(clazz, configMapAsJsonObject)
                .doOnSuccess(eventProcessors::add)
                .flatMapCompletable(processor -> processor.register(startupContext))
                .doOnError(ex -> defaultLogger.error("failed to register " + getType()
                        + " event handler, error: ", ex))
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }

    /**
     * The common logic for both reactive and non-reactive DnpApplicationVerticleDelegate
     * to register message handlers
     *
     * @param configMapAsJsonObject  - module config
     * @param messageHandlersClasses - a list of scanned message handler classes
     * @return Completable
     */
    private Completable registerMessageHandlers(JsonObject configMapAsJsonObject, List<Class> messageHandlersClasses) {
        return Single.just(messageHandlersClasses)
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(classHandler ->
                                createAndRegisterMessageHandlerProcessor(classHandler, configMapAsJsonObject)
                                        // ignore the error if handlers fail to register
                                        .onErrorComplete()))
                .doOnComplete(() -> defaultLogger.info("Total {} Message Handlers registered: {}",
                        getType(), messageProcessors.size()));
    }

    /**
     * The common logic for both reactive and non-reactive DnpApplicationVerticleDelegate
     * to create each message handler processor
     *
     * @param clazz                 - message handler class
     * @param configMapAsJsonObject - module config
     * @return Completable
     */
    private Completable createAndRegisterMessageHandlerProcessor(Class clazz, JsonObject configMapAsJsonObject) {
        return createMessageProcessor(clazz, configMapAsJsonObject)
                .doOnSuccess(messageProcessors::add)
                .flatMapCompletable(processor -> processor.register(startupContext))
                .doOnError(e -> defaultLogger.error("failed to register {} message handler, error: ", getType(), e))
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }

    abstract Single<TLEventProcessor> createProcessor(Class clazz, JsonObject configMapAsJsonObject);

    /**
     * The abstract method for reactive and non-reactive DnpApplicationVerticleDelegate
     * to create different type of message handler processor
     *
     * @param clazz                 - message handler class
     * @param configMapAsJsonObject - module config
     * @return Single of TLMessageProcessor
     */
    abstract Single<TLMessageProcessor> createMessageProcessor(Class clazz, JsonObject configMapAsJsonObject);

    private Completable registerApplicationModules(ModuleContext moduleContext, List<Class> modulesClasses) {
        return Single.just(modulesClasses)
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(appModuleClass ->
                                createModule(appModuleClass)
                                        .map(appModuleHolders::add)
                                        .ignoreElement()
                                        //createModule(classHandler)
                                        .andThen(loadSchemasToCacheRepo(moduleContext, appModuleClass, defaultLogger))
                                        // ignore the error if modules fails to register or fail to load schemas,
                                        // move to next
                                        .onErrorComplete()))
                .doOnComplete(() ->
                        defaultLogger.debug("Total {} Application Modules registered: {}",
                                getType(), appModuleHolders.size()));
    }

    protected abstract Single<TLApplicationModuleHolder> createModule(Class clazz);


    @Override
    Completable onStartup() {
        if (CollectionUtils.isEmpty(appModuleHolders)) {
            defaultLogger.info("No {} application modules found to start", getType());
            return Completable.complete();
        }

        var appStarters = appModuleHolders.stream()
                .peek(moduleHolder -> defaultLogger.info("Starting {}", moduleHolder.toString()))
                .map(moduleHolder ->
                        startModule(moduleHolder)
                                .doOnError(ex -> defaultLogger.error("Failed to start " + getType()
                                        + " application module", ex))
                                .onErrorComplete())
                .collect(Collectors.toList());

        return Completable.merge(appStarters)
                .andThen(Completable.defer(TLPolicyLoader::initializePolicyMapFromOpa))
                .doOnComplete(() -> defaultLogger.info("Successfully started all {} application modules", getType()));
    }

    @Override
    Completable onStop() {
        if (appModuleHolders.size() > 0 && startupContext != null) {
            return Observable.fromIterable(appModuleHolders)
                    .doOnNext(moduleHolder -> defaultLogger.info("Stopping {}", moduleHolder.toString()))
                    .flatMapCompletable(this::stopModule)
                    .doOnError(ex -> defaultLogger.error(
                            "Failed to stop " + getType() + " application module", ex))
                    .onErrorComplete()
                    .doOnComplete(() -> defaultLogger.info("Successfully stopped all {} application modules",
                            getType()));
        }
        return Completable.complete()
                .doOnComplete(() -> defaultLogger.info("No {} application modules found to stop", getType()));
    }

    @Override
    Completable rxUnRegisterConsumers() {
        /*
         * Unregister processors.
         */

        var unregisterProcessorsCompletable = eventProcessors.stream()
                .peek(eventProcessor -> defaultLogger.debug("Unregistering handler: "
                        + eventProcessor.getClass().getName()))
                .map(processor -> processor.unregister(startupContext))
                .collect(Collectors.toList());

        return Completable.merge(unregisterProcessorsCompletable)
                .doOnComplete(() ->
                        defaultLogger.debug("Successfully unregistered {} event handlers and processors", getType()))
                .doOnError(ex -> defaultLogger.error("Failed to unregister " + getType()
                        + " event handlers and processors", ex))
                .onErrorComplete();
    }

    private Completable startModule(TLApplicationModuleHolder moduleHolder) {
        return RxUtils.rxBlocking(() -> moduleHolder.onStart(startupContext), TLBaseVerticle.threadPool);
    }

    private Completable stopModule(TLApplicationModuleHolder moduleHolder) {
        return RxUtils.rxBlocking(() -> moduleHolder.onFinish(startupContext), TLBaseVerticle.threadPool);
    }

    /**
     * Builds a common event helper from the various objects required for common handlers.
     *
     * @param scanResultHelper Contains objects needed to instantiate common helpers
     * @return object with packed information
     */
    private CommonEventHandlerHelper getCommonEventHelper(ScanResultHelper scanResultHelper) {
        return scanResultHelper.getCommonHandlerInfo()
                .getOrDefault(this.getClass(), new CommonEventHandlerHelper(new HashMap<>()));
    }
}
