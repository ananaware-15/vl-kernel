package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.annotations.ScanResultHelper;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.handlers.conditions.CommonConditionEventHandler;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLActivityHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLNotificationHandlersRepo;
import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;
import com.tracelink.dnp.utils.parser.JsonObject;

import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.AccessControlUtils.initModuleAccessControlContext;

abstract class DnpBaseApplicationVerticleDelegate extends InternalDelegate {
    TLContext startupContext;
    protected List<TLApplicationModuleHolder> appModuleHolders = Lists.newArrayList();
    protected List<TLEventProcessor> eventProcessors = Lists.newArrayList();
    protected List<TLMessageProcessor> messageProcessors = Lists.newArrayList();
    protected TLDecidersRepo decidersRepo = TLDecidersRepo.getInstance();
    protected TLActivityHandlersRepo activityHandlersRepo = TLActivityHandlersRepo.getInstance();
    protected TLNotificationHandlersRepo notificationHandlersRepo = TLNotificationHandlersRepo.getInstance();
    private TLMessagePipelineManager messagePipelineManager;


    enum Type {
        Dnp,
        DnpRx,
        DnpJs
    }

    DnpBaseApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
        ProducerRegistry.getInstance().init(getVertex());
        MPFConfigRetrieverRegistry.getInstance().init(getVertex());
        MPFMessagePipelineManagerRegistry.getInstance().init(parent.moduleContext, parent.baseLogger, getVertex());
        messagePipelineManager = MPFMessagePipelineManagerRegistry.getInstance().getTlMessagePipelineManager();
    }

    @Override
    Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<Class> appModuleClasses) {
        return Observable.fromIterable(appModuleClasses)
                .flatMapCompletable(appModuleClass ->
                        SchemasRepo.getInstance(parent.getRxVertx(), defaultLogger)
                                .loadJarSchemasToCacheRepo(moduleContext, appModuleClass)
                                .doOnError(error ->
                                        defaultLogger.error("Failed to load " + getType() + " schemas ", error)))
                .doOnError(error -> defaultLogger.error("Failed " + getType() + " schema loading ", error))
                .doOnComplete(() -> defaultLogger.info("Successfully loaded {} schemas", getType()));
    }

    protected abstract Type getType();

    protected abstract Maybe<TLContext> createStartupContext(ModuleContext moduleContext,
                                                             JsonObject configMapAsJsonObject);

    HeadersInternalRequestHeaderV2 createStartupHeaders(ModuleContext moduleContext,
                                                        JsonObject configMapAsJsonObject) {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withDataspace(configMapAsJsonObject.getString("initialOutboundDataSpace"));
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
        JsonObject configMapAsJson = JsonObject.of(moduleContext.getConfigMap());
        List<Class> eventHandlersClasses = scanResultHelper.getEventHandlersMap()
                .getOrDefault(this.getClass(), new ArrayList<>());
        List<Class> modulesClasses = scanResultHelper.getModulesMap()
                .getOrDefault(this.getClass(), new ArrayList<>());
        List<Class> messageHandlersClasses = scanResultHelper.getMessageHandlersMap()
                .getOrDefault(this.getClass(), new ArrayList<>());

        String errMsg = "Error While registering {} with {}";

        return registerApplicationModules(parent.moduleContext, modulesClasses)
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "modules", err))
                .doOnComplete(() -> initModuleAccessControlContext(moduleContext, modulesClasses))
                .andThen(Maybe.defer(() -> createStartupContext(moduleContext, configMapAsJson)))
                .doOnSuccess(ctx -> startupContext = ctx)
                .doOnError(err -> defaultLogger.error("fail to build startupContext"))
                .ignoreElement()
                .andThen(Completable.defer(() -> registerEventHandlers(configMapAsJson, eventHandlersClasses)))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "event handlers", err))
                .andThen(Completable.defer(() -> registerMessageHandlers(configMapAsJson, messageHandlersClasses)))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "message handlers", err))
                .andThen(Completable.defer(() -> postRegistration(moduleContext, scanResultHelper)))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "post event handler registration", err));
    }

    protected Completable registerEventHandlers(JsonObject configMapAsJsonObject,
                                                List<Class> handlersClasses) {
        return Single.just(handlersClasses)
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(classHandler ->
                                createAndRegisterProcessor(classHandler, configMapAsJsonObject)
                                        // ignore the error if handlers fail to register
                                        .onErrorComplete()))
                .doOnComplete(() -> defaultLogger.info("Total {} Event Handlers registered: {}",
                        getType(), eventProcessors.size()));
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
     * Any application vertical delegate can execute specific functionality regarding registering services by
     * overriding this method, called at the very end of the registration process.
     *
     * @param moduleContext    - module context
     * @param scanResultHelper - scan result that carry event handlers, message handlers and application modules
     * @return Completable
     */
    protected Completable postRegistration(ModuleContext moduleContext, ScanResultHelper scanResultHelper) {
        return Completable.complete();
    }

    @Override
    Completable startMessagePipelineManager(ModuleContext moduleContext, ScanResultHelper scanResultHelper) {

        if (scanResultHelper.getMessageHandlersMap().size() == 0) {
            // No message handler scanned, no need to start message pipeline manager
            return Completable.complete();
        } else {
            return messagePipelineManager.start()
                    .doOnError(err -> defaultLogger.error("Fail to start message pipeline manager", err))
                    .doOnComplete(() -> defaultLogger.info("Successfully start the message pipeline"));
        }
    }

    /**
     * The common logic for both reactive and non-reactive DnpApplicationVerticleDelegate
     * to register message handlers
     *
     * @param configMapAsJsonObject  - module config
     * @param messageHandlersClasses - a list of scanned message handler classes
     * @return Completable
     */
    protected Completable registerMessageHandlers(JsonObject configMapAsJsonObject,
                                                  List<Class> messageHandlersClasses) {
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

    protected Completable registerApplicationModules(ModuleContext moduleContext, List<Class> modulesClasses) {
        return Single.just(modulesClasses)
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(appModuleClass ->
                                createModule(appModuleClass)
                                        .map(appModuleHolders::add)
                                        .ignoreElement()
                                        // ignore the error if modules fails to register or fail to load schemas,
                                        // move to next
                                        .onErrorComplete()))
                .doOnComplete(() ->
                        defaultLogger.debug("Registered {} {} Application Modules for module {}",
                                appModuleHolders.size(), getType(), moduleContext.getModuleName()));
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
                                        + " application module", ex)))
                .collect(Collectors.toList());

        return Completable.merge(appStarters)
                .andThen(Completable.defer(() -> parent.getPolicyLoader().initializePolicyMapFromOpa()))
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
                    .doOnComplete(() -> {
                        defaultLogger.info("Successfully stopped all ({}) {} application modules",
                                appModuleHolders.size(), getType());
                        appModuleHolders.clear();
                    });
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
                .doOnComplete(() -> {
                    defaultLogger.debug("Successfully unregistered ({}) {} event handlers and processors",
                            eventProcessors.size(), getType());
                    eventProcessors.clear();
                })
                .doOnError(ex -> defaultLogger.error("Failed to unregister " + getType()
                        + " event handlers and processors", ex))
                .onErrorComplete();
    }

    private Completable startModule(TLApplicationModuleHolder moduleHolder) {
        return moduleHolder.onStart(startupContext);
    }

    private Completable stopModule(TLApplicationModuleHolder moduleHolder) {
        return moduleHolder.onFinish(startupContext);
    }
}
