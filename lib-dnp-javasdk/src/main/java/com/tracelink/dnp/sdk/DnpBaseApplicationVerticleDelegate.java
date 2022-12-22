package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.appregister.ProxyEventScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.conditions.CommonConditionEventHandler;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.proxy.ProxyEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.DnpMessageProcessorBuilderBase;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.error.TLDefaultMpfErrorHandler;
import com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.MessageFlowRuntimeHandlerV1;
import com.tracelink.dnp.sdk.handlers.transitions.CommonTransitionEventHandler;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.health.check.HealthCheck;
import com.tracelink.dnp.sdk.models.ProxyEvent;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.sdk.utils.TransitionKey;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_MESSAGE_FLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.AccessControlUtils.initModuleAccessControlContext;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_FLOW_MESSAGE_SERVICE;

abstract class DnpBaseApplicationVerticleDelegate extends InternalDelegate {
    TLContext startupContext;
    private final TLMessagePipelineManager messagePipelineManager;
    private final List<ModuleHealthCheck> moduleHealthChecks = new ArrayList<>();
    private final List<String> knownFailedRegisterEventTopics = new ArrayList<>();
    private static final long VERIFY_REGISTERED_EVENT_HANDLERS_INTERVAL = 10000;
    private long verifyRegisteredEventHandlersTimerId;

    DnpBaseApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
        ProducerRegistry.getInstance().init(getVertex());
        MPFConfigRetriever.getInstance().init(getVertex());
        MPFPayloadScanner.init(parent.moduleContext);
        MPFKafkaProducer.init(getVertex(), parent.moduleContext);
        parent.getPipelineManagerRegistry().addPipelineManagerForApp(parent.moduleContext, parent.baseLogger,
                getVertex(), parent.getMessageHandlerRegistry());
        messagePipelineManager = parent.getPipelineManagerRegistry()
                .getTlMessagePipelineManager(parent.moduleContext.getAppName());
    }

    HeadersInternalRequestHeaderV2 createStartupHeaders(ModuleContext moduleContext,
                                                        JsonObject configMapAsJsonObject) {
        String ownerId = configMapAsJsonObject.getString("initialOwner");
        var headerContext = new HeaderContextV2()
                .withAppName(moduleContext.getAppName())
                .withOwnerId(ownerId)
                .withAuthzToken("");
        return new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withContextualOwner(ownerId)
                .withStack(CallStackUtils.buildCallStackStartup(moduleContext, defaultLogger))
                .withDataspace(configMapAsJsonObject.getString("initialOutboundDataSpace"));
    }

    @Override
    protected Completable onConfigChange(Map<String, Object> configMap) {
        JsonObject config = JsonObject.of(configMap);

        return super.onConfigChange(configMap)
                .andThen(Maybe.defer(() -> createStartupContext(parent.moduleContext, config)))
                .flatMapCompletable(ctx -> Single.just(appModuleHolders)
                        .flatMapCompletable(appModules -> Observable.fromIterable(appModules)
                                .flatMapCompletable(appModule -> appModule.onConfigChange(ctx))));
    }

    /**
     * Method to register event handlers, message handlers and start application module
     *
     * @param moduleContext  - Module context
     * @param scannerResults - Scan result that carry event handlers, message handlers, and application modules
     * @return Completable
     */
    @Override
    protected Completable registerHandlersAndAppModules(ModuleContext moduleContext,
                                                        TLAppScannerResults scannerResults) {

        JsonObject config = new JsonObject(moduleContext.getConfigMap());

        return registerApplicationModules(moduleContext, scannerResults.getAppModules())
                .doOnError(err -> logRegisterError("modules", err))
                .doOnComplete(() -> initModuleAccessControlContext(moduleContext, appModuleHolders))
                .andThen(Maybe.defer(() -> createStartupContext(moduleContext, config)))
                .doOnSuccess(ctx -> startupContext = ctx)
                .doOnError(err -> defaultLogger.error("Failed to build startupContext", err))
                .ignoreElement()
                .andThen(Completable.defer(() -> registerEventHandlers(config, scannerResults.getEventHandlers())))
                .doOnError(err -> logRegisterError("event handlers", err))
                .andThen(Completable.defer(() -> registerProxyEventHandlers(config, scannerResults.getProxyHandlers())))
                .doOnError(err -> logRegisterError("proxy event handlers", err))
                .andThen(Completable.defer(() -> registerMessageHandlers(config, scannerResults.getMessageHandlers())))
                .doOnError(err -> logRegisterError("message handlers", err))
                .andThen(Completable.defer(() -> registerErrorMessageHandlers(config,
                        scannerResults.getErrorMessageHandlers())))
                .doOnError(err -> logRegisterError("error message handlers", err))
                .andThen(Completable.defer(() -> registerConditionTransitions(moduleContext, scannerResults)))
                .doOnError(err -> logRegisterError("condition/transition handlers", err))
                .andThen(Completable.defer(() -> postRegistration(moduleContext, scannerResults)))
                .doOnError(err -> logRegisterError("post registration", err))
                .andThen(Completable.fromAction(() -> {
                    verifyRegisteredEventHandlersTimerId = getVertex().setPeriodic(
                            VERIFY_REGISTERED_EVENT_HANDLERS_INTERVAL,
                            (id) -> Maybe.empty()
                                    .flatMap(ign -> verifyRegisteredEventHandlers().toMaybe())
                                    .subscribeOn(Schedulers.io())
                                    .subscribe(Functions.emptyConsumer(),
                                            ex -> logRegisterError(
                                                    "VerifyRegisteredEventHandlers Timer [ "
                                                            + id + " ] callback failed", ex),
                                            Functions.EMPTY_ACTION)
                    );
                }))
                .doOnError(err -> logRegisterError("verify registered event handlers", err));
    }

    private void logRegisterError(String msgSuffix, Throwable err) {
        String msg = String.format("Error while registering %s with %s", getType(), msgSuffix);
        defaultLogger.error(msg, err);
    }

    private Completable registerApplicationModules(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return Flowable.fromIterable(scanRecords)
                .flatMapCompletable(record -> createModule(record)
                        .doOnSuccess(e -> appModuleHolders.add(e))
                        .doOnError(err -> defaultLogger.error("Error While Creating Module Holder Record", err))
                        .ignoreElement()
                        // Ignore error if module fails to register
                        .onErrorComplete())
                .doOnComplete(() ->
                        defaultLogger.debug("Registered {} {} Application Modules for module {}",
                                appModuleHolders.size(), getType(), moduleContext.getModuleName()));
    }

    protected abstract Single<TLApplicationModuleHolder> createModule(ScanRecord scanRecord);

    protected abstract Maybe<TLContext> createStartupContext(ModuleContext moduleContext, JsonObject config);

    private Completable registerEventHandlers(JsonObject config, List<ScanRecord> scanRecords) {
        TitleBanner.logSection(defaultLogger, "REGISTER EVENT HANDLERS");
        return Flowable.fromIterable(scanRecords)
                .parallel(4)
                .runOn(Schedulers.io())
                .flatMap(record -> createEventProcessor(record, config)
                        .doOnSuccess(eventProcessors::add)
                        .doOnSuccess(proc -> defaultLogger.debug("Created {} event handler [{}]",
                                getType(), proc.getInput()))
                        .doOnError(ex -> defaultLogger.error("Failed to create " + getType()
                                + " event handler", ex))
                        .flatMapCompletable(proc -> proc.register(startupContext)
                                .doOnComplete(() -> defaultLogger.info("Registered {} event handler [{}]",
                                        getType(), proc.getInput()))
                                .doOnError(ex -> defaultLogger.error("Failed to register " + getType()
                                        + " event handler [" + proc.getInput() + "]", ex))
                                // Ignore error if handler fails to register
                                .onErrorComplete())
                        .toFlowable())
                .sequential()
                .doOnComplete(() -> defaultLogger.info("Total {} Event Handlers registered: {}",
                        getType(), eventProcessors.size()))
                .ignoreElements();
    }

    private Completable verifyRegisteredEventHandlers() {
        return Observable.just(eventProcessors)
                .flatMapIterable(eventProcessors -> {
                    eventProcessors.stream().forEach(eventProcessor -> {
                        if (!eventProcessor.isRegistered()) {
                            if (!knownFailedRegisterEventTopics.contains(eventProcessor.getEventTopic())) {
                                // TODO: do something meaningful with result e.g. trigger healthcheck, metric
                                defaultLogger.error("Event handler [" + eventProcessor.getEventTopic()
                                        + "] is not registered");
                                knownFailedRegisterEventTopics.add(eventProcessor.getEventTopic());
                            }
                        } else {
                            if (knownFailedRegisterEventTopics.contains(eventProcessor.getEventTopic())) {
                                knownFailedRegisterEventTopics.remove(eventProcessor.getEventTopic());
                                defaultLogger.debug("Event handler [" + eventProcessor.getEventTopic()
                                        + "] was not registered but is now registered");
                            }
                        }
                    });
                    return eventProcessors;
                }).ignoreElements();
    }

    protected abstract Single<TLEventProcessor> createEventProcessor(ScanRecord scanRecord, JsonObject config);

    private Completable registerProxyEventHandlers(JsonObject config, List<ScanRecord> scanRecords) {
        int eventHandlerCount = eventProcessors.size();
        TitleBanner.logSection(defaultLogger, "REGISTER PROXY EVENT HANDLERS");
        return Flowable.fromIterable(scanRecords)
                .flatMapCompletable(record -> createProxyEventProcessor(record, config)
                        .doOnSuccess(eventProcessors::add)
                        .doOnError(ex -> defaultLogger.error("Failed to create " + getType()
                                + " proxy event handler", ex))
                        .flatMapCompletable(processor -> processor.register(startupContext)
                                .doOnComplete(() -> defaultLogger.info("Registered {} proxy event handler [{}]",
                                        getType(), processor.getInput()))
                                .doOnError(ex -> defaultLogger.error("Failed to register " + getType()
                                        + " proxy event handler [" + processor.getInput() + "]", ex)))
                        // Ignore error if event handler fails to register
                        .onErrorComplete())
                .doOnComplete(() -> defaultLogger.info("Total {} Proxy Event Handlers registered: {}",
                        getType(), eventProcessors.size() - eventHandlerCount));
    }

    private Single<TLEventProcessor> createProxyEventProcessor(ScanRecord scanRecord, JsonObject config) {
        return Single.just(scanRecord)
                .map(ProxyEventScanRecord.class::cast)
                .map(ProxyEventScanRecord::getProxyEvent)
                .flatMap(this::validateProxyEvent)
                .map(ProxyEventHandlerRx::new)
                .flatMap(handler -> setupEventProcessorBuilder(config, handler)
                        .buildProxy(parent.moduleContext.getPrefix()));
    }

    private Single<ProxyEvent> validateProxyEvent(ProxyEvent proxyEvent) {
        return Single.fromCallable(() -> {
            List<String> missing = Lists.newArrayList();
            if (StringUtils.isAnyEmpty(proxyEvent.getInput(), proxyEvent.getOutput(), proxyEvent.getTargetApp())) {
                if (StringUtils.isEmpty(proxyEvent.getInput())) {
                    missing.add("input");
                }
                if (StringUtils.isEmpty(proxyEvent.getOutput())) {
                    missing.add("output");
                }
                if (StringUtils.isEmpty(proxyEvent.getTargetApp())) {
                    missing.add("targetApp");
                }
                throw new IllegalArgumentException("Invalid proxy event [" + proxyEvent + "], missing: " + missing);
            }

            return proxyEvent;
        });
    }

    private Completable registerMessageHandlers(JsonObject config, List<ScanRecord> scanRecords) {
        TitleBanner.logSection(defaultLogger, "REGISTER MESSAGE HANDLERS");
        return Flowable.fromIterable(scanRecords)
                .parallel(4)
                .runOn(Schedulers.io())
                .flatMap(record -> createMessageProcessor(record, config)
                        .doOnSuccess(messageProcessors::add)
                        .doOnSuccess(proc -> defaultLogger.debug("Created {} message handler [{}]",
                                getType(), proc.getName()))
                        .doOnError(ex -> defaultLogger.error("Failed to create " + getType()
                                + " message handler", ex))
                        .flatMapCompletable(proc -> proc.register(startupContext, parent.getMessageHandlerRegistry())
                                .doOnComplete(() -> defaultLogger.info("Registered {} message handler [{}]",
                                        getType(), proc.getName()))
                                .doOnError(ex -> defaultLogger.error("Failed to register " + getType()
                                        + " message handler [" + proc.getName() + "]", ex))
                                // Ignore error if handler fails to register
                                .onErrorComplete())
                        .toFlowable())
                .sequential()
                .doOnComplete(() -> defaultLogger.info("Total {} Message Handlers registered: {}",
                        getType(), messageProcessors.size()))
                .ignoreElements()
                .andThen(Completable.defer(() -> registerMessageFlowRuntimeHandler(config)));
    }

    /**
     * Register custom error message handlers along with the default error handler.
     *
     * @param config Config JSON
     * @param scanRecords List of error message handler scan records
     * @return Completable when registration has finished
     */
    private Completable registerErrorMessageHandlers(JsonObject config, List<ScanRecord> scanRecords) {
        TitleBanner.logSection(defaultLogger, "REGISTER ERROR MESSAGE HANDLERS: " + scanRecords.size());
        return Flowable.fromIterable(scanRecords)
                .parallel(4)
                .runOn(Schedulers.io())
                .flatMap(record -> createMessageProcessor(record, config)
                        .doOnSuccess(errorMessageProcessors::add)
                        .doOnSuccess(proc -> defaultLogger.debug("Created {} error message handler [{}]",
                                getType(), proc.getName()))
                        .doOnError(ex -> defaultLogger.error("Failed to create " + getType()
                                + " error message handler", ex))
                        .flatMapCompletable(proc -> proc.register(startupContext, parent.getMessageHandlerRegistry())
                                .doOnComplete(() -> defaultLogger.info("Registered {} error message handler [{}]",
                                        getType(), proc.getName()))
                                .doOnError(ex -> defaultLogger.error("Failed to register " + getType()
                                        + " error message handler [" + proc.getName() + "]", ex))
                                // Ignore error if handler fails to register
                                .onErrorComplete())
                        .toFlowable())
                .sequential()
                .doOnComplete(() -> defaultLogger.info("Total {} Error Message Handlers registered: {}",
                                    getType(), errorMessageProcessors.size()))
                .ignoreElements()
                .andThen(Completable.defer(() -> registerDefaultErrorMessageHandler(config)));
    }

    /**
     * Register the default error message handler.
     *
     * @param config Config JSON
     * @return Completable when default handler is registered
     */
    private Completable registerDefaultErrorMessageHandler(JsonObject config) {
        defaultLogger.info("Registering Default Error Message Handler");
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("error");
        messageHandler.setMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE);
        messageHandler.setMessageService(DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE);
        messageHandler.setHandlerStyle(HandlerStyle.RX);
        messageHandler.setHandlerVersion(2);
        messageHandler.setDisableTranslation(false);
        return DnpMessageProcessorBuilderBase.createMessageProcessorBuilder(new TLDefaultMpfErrorHandler())
                .withVertx(getVertex())
                .withModuleConfig(config)
                .withModuleContext(parent.moduleContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withJsContextPoolSupplier(parent.getContextPoolConductor()::getPoolForHandler)
                .withScanRecord(new MessageScanRecord(messageHandler))
                .buildRx().flatMapCompletable(proc -> proc.register(startupContext, parent.getMessageHandlerRegistry())
                            .doOnComplete(() -> errorMessageProcessors.add(proc)))
                .doOnComplete(() -> defaultLogger.info("Registered Default Error Message Handler"));
    }

    /**
     * Register the MessageFlow runtime message handler, if a message flow is configured.
     *
     * @param config Config JSON
     * @return Completable when handler is registered
     */
    private Completable registerMessageFlowRuntimeHandler(JsonObject config) {
        defaultLogger.info("Registering Message Flow Runtime Handler");
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("decider");
        messageHandler.setMessageType(MPF_MESSAGE_FLOW_MESSAGE_TYPE);
        messageHandler.setMessageService(MESSAGE_FLOW_MESSAGE_SERVICE);
        messageHandler.setHandlerStyle(HandlerStyle.RX);
        messageHandler.setHandlerVersion(2);
        messageHandler.setDisableTranslation(false);
        return DnpMessageProcessorBuilderBase.createMessageProcessorBuilder(new MessageFlowRuntimeHandlerV1())
                .withVertx(getVertex())
                .withModuleConfig(config)
                .withModuleContext(parent.moduleContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withJsContextPoolSupplier(parent.getContextPoolConductor()::getPoolForHandler)
                .withScanRecord(new MessageScanRecord(messageHandler))
                .buildRx().flatMapCompletable(proc -> proc.register(startupContext, parent.getMessageHandlerRegistry())
                        .doOnComplete(() -> messageProcessors.add(proc)))
                .doOnComplete(() -> defaultLogger.info("Registered MessageFlow Runtime Message Handler"));
    }

    protected abstract Single<TLMessageProcessor> createMessageProcessor(ScanRecord scanRecord, JsonObject config);

    /**
     * Any application vertical delegate can execute specific functionality regarding registering services by
     * overriding this method, called at the very end of the registration process.
     *
     * @param moduleContext  - Module context
     * @param scannerResults - Scan result that carry event handlers, message handlers, and application modules
     * @return Completable
     */
    protected Completable registerConditionTransitions(ModuleContext moduleContext,
                                                       TLAppScannerResults scannerResults) {
        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        return createCommonEventHandlerHelper(moduleContext, scannerResults)
                .flatMapCompletable(helper -> registerCommonEventHandlers(moduleContext, config, helper));
    }

    /**
     * Builds object with transition and condition handler maps.
     *
     * @param moduleContext  Module information
     * @param scannerResults Contains raw condition and transition information
     * @return helper with condition/transition maps
     */
    protected Single<CommonEventHandlerHelper> createCommonEventHandlerHelper(
            ModuleContext moduleContext, TLAppScannerResults scannerResults) {
        var conditionMaps = buildConditionMap(moduleContext, scannerResults.getConditionHandlers());
        var transitionMaps = buildTransitionMap(moduleContext, scannerResults.getTransitionHandlers());

        return Single.zip(conditionMaps, transitionMaps,
                (conditions, transitions) -> new CommonEventHandlerHelper()
                        .withConditions(conditions)
                        .withTransitions(transitions));
    }

    /**
     * Builds a map of each unique transition type with its corresponding handler.
     *
     * @param moduleContext     Module information
     * @param conditionHandlers Scanned files for handlers
     * @return Map of key, handler
     */
    protected abstract Single<Map<TransitionKey, Object>> buildConditionMap(ModuleContext moduleContext,
                                                                            List<ScanRecord> conditionHandlers);

    /**
     * Builds a map of each unique transition type with its corresponding handler.
     *
     * @param moduleContext      Module information
     * @param transitionHandlers Scanned files for handlers
     * @return Map of key, handler
     */
    protected abstract Single<Map<TransitionKey, Object>> buildTransitionMap(ModuleContext moduleContext,
                                                                             List<ScanRecord> transitionHandlers);

    /**
     * Registers a copy of every common event handler not specific to the module.
     *
     * @param moduleContext         Module information
     * @param configMapAsJsonObject module config
     * @param commonHelper          Contains objects needed to instantiate common helpers
     * @return Completable for registration
     */
    protected Completable registerCommonEventHandlers(ModuleContext moduleContext,
                                                      JsonObject configMapAsJsonObject,
                                                      CommonEventHandlerHelper commonHelper) {
        CommonConditionEventHandler conditionEventHandler =
                new CommonConditionEventHandler(moduleContext, commonHelper.getConditions(), getType());

        CommonTransitionEventHandler transitionEventHandler =
                new CommonTransitionEventHandler(moduleContext, commonHelper.getTransitions(), getType());

        return createConditionProcessor(configMapAsJsonObject, commonHelper, conditionEventHandler)
                .andThen(Completable.defer(() ->
                        createTransitionProcessor(configMapAsJsonObject, commonHelper, transitionEventHandler)))
                .andThen(Completable.fromAction(() -> {
                    conditions.addAll(commonHelper.getConditions().values());
                    transitions.addAll(commonHelper.getTransitions().values());
                }));
    }

    /**
     * Function to create the CommonConditionHandler - must be specific to type of delegate.
     *
     * @param commonHandler         handler to register
     * @param configMapAsJsonObject map of config
     * @param commonHelper          Map of condition information
     * @return Completable
     */
    protected Completable createConditionProcessor(JsonObject configMapAsJsonObject,
                                                   CommonEventHandlerHelper commonHelper,
                                                   CommonConditionEventHandler commonHandler) {
        return conditionMapsEmpty(commonHelper)
                ? Completable.complete()
                : Single.fromCallable(() -> commonHandler)
                       .map(DnpEventHandlerRx.class::cast)
                       .doOnError(ex -> defaultLogger.error("This not a valid condition event handler", ex))
                       .flatMap(handler ->
                               buildEventProcessor(commonHandler.getScanRecord(), configMapAsJsonObject, handler))
                       .flatMapCompletable(this::registerCommonEventProcessor)
                       .doOnComplete(() -> defaultLogger.info("Total {} Condition Handlers registered: {}",
                               getType(), commonHelper.getConditions().size()));
    }

    /**
     * Function to create the CommonTransitionHandler - must be specific to type of delegate.
     *
     * @param commonHandler         Handler to register
     * @param configMapAsJsonObject map of config
     * @param commonHelper          Map of transition information
     * @return Completable
     */
    protected Completable createTransitionProcessor(JsonObject configMapAsJsonObject,
                                                    CommonEventHandlerHelper commonHelper,
                                                    CommonTransitionEventHandler commonHandler) {
        return transitionMapsEmpty(commonHelper)
                ? Completable.complete()
                : Single.fromCallable(() -> commonHandler)
                       .map(DnpEventHandlerRx.class::cast)
                       .doOnError(ex -> defaultLogger.error("This not a valid transition event handler", ex))
                       .flatMap(handler ->
                               buildEventProcessor(commonHandler.getScanRecord(), configMapAsJsonObject, handler))
                       .flatMapCompletable(this::registerCommonEventProcessor)
                       .doOnComplete(() -> defaultLogger.info("Total {} Transition Handlers registered: {}",
                               getType(), commonHelper.getTransitions().size()));
    }

    /**
     * Called when all registrations are complete.
     *
     * @param moduleContext  - Module context
     * @param scannerResults - Scan result that carry event handlers, message handlers, and application modules
     * @return Completable
     */
    protected Completable postRegistration(ModuleContext moduleContext, TLAppScannerResults scannerResults) {
        return Completable.complete();
    }

    @Override
    Completable startMessagePipelineManager(ModuleContext moduleContext, TLAppScannerResults scannerResults) {
        // If no message handlers found by the scan, then no need to start message pipeline manager
        return CollectionUtils.isEmpty(scannerResults.getMessageHandlers())
                || PropertiesUtils.disableLocalMessageHandlers()
                ? Completable.complete()
                : messagePipelineManager.start(parent.createContextReqsCarrier(), moduleContext.getAppName())
                .doOnError(err -> defaultLogger.error("Fail to start message pipeline manager", err))
                .doOnComplete(() -> defaultLogger.info("Successfully start the message pipeline"));
    }

    @Override
    Completable onStartup() {
        if (CollectionUtils.isEmpty(appModuleHolders)) {
            defaultLogger.info("No {} application modules found to start", getType());
            return Completable.complete();
        }

        var appStarters = appModuleHolders.stream()
                .peek(moduleHolder -> defaultLogger.info("Starting {}", moduleHolder.toString()))
                .map(moduleHolder -> createAndRegisterModuleHealthCheck(moduleHolder)
                        .doOnError(ex -> defaultLogger.error("Failed to create or start health check on "
                                + getType() + " " + moduleHolder, ex))
                        .doOnComplete(() -> defaultLogger.info("Successfully started health check on "
                                + getType() + " " + moduleHolder))
                        .andThen(Completable.defer(() -> startModule(moduleHolder)
                                .doOnError(ex -> defaultLogger.error("Failed to start "
                                        + getType() + " " + moduleHolder, ex)))))
                .collect(Collectors.toList());

        return Completable.merge(appStarters)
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
                    })
                    .andThen(Completable.fromAction(() -> messagePipelineManager.stop().subscribe()));
        }
        return Completable.complete()
                .doOnComplete(() -> defaultLogger.info("No {} application modules found to stop", getType()));
    }

    @Override
    Completable rxUnRegisterConsumers() {
        /*
         * Unregister processors.
         */
        return Completable.merge(List.of(unregisterEventProcessors(),
                unregisterMessageProcessors(),
                unregisterErrorMessageProcessors()));
    }

    private Completable unregisterMessageProcessors() {
        return Single.just(messageProcessors)
                .flatMapCompletable(processors -> Observable.fromIterable(processors)
                        .flatMapCompletable(processor ->
                                processor.unregister(startupContext, parent.getMessageHandlerRegistry())
                                        .doOnComplete(() -> defaultLogger.info("Unregistered {} message handler [{}]",
                                                getType(), processor.getName()))
                                        .doOnError(ex -> defaultLogger.error("Failed to unregister " + getType()
                                                + " message handler [" + processor.getName() + "]", ex))
                                        .onErrorComplete()))
                .doOnComplete(() -> {
                    defaultLogger.info("Unregistered ({}) {} message handlers and processors",
                            messageProcessors.size(), getType());
                    messageProcessors.clear();
                });
    }

    /**
     * Unregister all error message handlers registered with the MessageHandlerRegistry.
     *
     * @return Completable when unregistering is complete
     */
    private Completable unregisterErrorMessageProcessors() {
        return Single.just(errorMessageProcessors)
                .flatMapCompletable(processors -> Observable.fromIterable(processors)
                        .flatMapCompletable(processor ->
                                processor.unregister(startupContext, parent.getMessageHandlerRegistry())
                                        .doOnComplete(() -> defaultLogger.info("Unregistered {} error message "
                                                        + "handler [{}]",
                                                getType(), processor.getName()))
                                        .doOnError(ex -> defaultLogger.error("Failed to unregister " + getType()
                                                + " error message handler [" + processor.getName() + "]", ex))
                                        .onErrorComplete()))
                .doOnComplete(() -> {
                    defaultLogger.info("Unregistered ({}) {} error message handlers and processors",
                            messageProcessors.size(), getType());
                    messageProcessors.clear();
                });
    }

    private Completable unregisterEventProcessors() {
        return Single.just(eventProcessors)
                .flatMapCompletable(processors -> Observable.fromIterable(processors)
                        .flatMapCompletable(processor -> processor.unregister(startupContext)
                                .doOnComplete(() -> defaultLogger.info("Unregistered {} event handler [{}]",
                                        getType(), processor.getInput()))
                                .doOnError(ex -> defaultLogger.error("Failed to unregister " + getType()
                                        + " event handler [" + processor.getInput() + "]", ex))
                                .onErrorComplete()))
                .doOnComplete(() -> {
                    defaultLogger.info("Unregistered ({}) {} event handlers and processors",
                            eventProcessors.size(), getType());
                    eventProcessors.clear();
                    getVertex().cancelTimer(verifyRegisteredEventHandlersTimerId);
                });
    }

    @Override
    List<ModuleHealthCheck> getModuleHealthChecks() {
        return moduleHealthChecks;
    }

    private Completable startModule(TLApplicationModuleHolder moduleHolder) {
        return moduleHolder.onStart(startupContext)
                .doOnError(e -> this.moduleHealthChecks.stream()
                        .filter(h -> h.getModuleHash() == parent.moduleContext.moduleHash())
                        // TLNK-48965 permanently set module health check to failed
                        .findFirst().ifPresentOrElse(h -> h.setHealthCheckPermanently("Module start failed", e),
                                () -> defaultLogger.error("Module start failed and no module healthcheck registered")));
    }

    private Completable createAndRegisterModuleHealthCheck(TLApplicationModuleHolder moduleHolder) {
        CircuitBreakerOptions circuitBreakerOptions = new CircuitBreakerOptions();
        circuitBreakerOptions.setMaxFailures(parent.moduleContext.getModuleHealthcheck().getMaxFailures());
        circuitBreakerOptions.setTimeout(parent.moduleContext.getModuleHealthcheck().getTimeout());

        return Completable.fromRunnable(() -> {
            HealthCheck.HealthCheckConfigs<?> configs = new HealthCheck.HealthCheckConfigs<>()
                    .withName(parent.moduleContext.getModuleName())
                    .withId(parent.moduleContext.moduleHash())
                    .withMillisecondsFrequency(parent.moduleContext.getModuleHealthcheck().getMilliSecondFrequency())
                    .withCircuitBreakerOptions(circuitBreakerOptions)
                    .withModuleContext(parent.moduleContext)
                    .withVertx(parent.getVertx())
                    .withLogger(defaultLogger);

            ModuleContext moduleContext = parent.moduleContext;
            ModuleHealthCheck moduleHealthCheck = new ModuleHealthCheck(
                    configs,
                    parent.moduleContext,
                    moduleHolder,
                    () -> createStartupContext(moduleContext, JsonObject.of(moduleContext.getConfigMap())));
            ApplicationHealthCheck.register(moduleHealthCheck);
            defaultLogger.info("Registered application health check {} [{}]",
                    configs.getName(), moduleHealthCheck.getModuleHash());
            moduleHealthChecks.add(moduleHealthCheck);
        });
    }

    private Completable unregisterModuleHealthCheck() {
        return Completable.fromRunnable(() -> {
            if (!moduleHealthChecks.isEmpty()) {
                moduleHealthChecks.forEach(ApplicationHealthCheck::unregister);
                moduleHealthChecks.clear();
            }
        });
    }

    private Completable stopModule(TLApplicationModuleHolder moduleHolder) {
        return unregisterModuleHealthCheck()
                .andThen(Completable.defer(() -> moduleHolder.onFinish(startupContext)));
    }

    /**
     * Takes a handler and registers the appropriate processor.
     *
     * @param scanRecord            scan record
     * @param configMapAsJsonObject map of config
     * @param handler               event handler being registered
     * @return Event Processor
     */
    @SuppressWarnings("rawtypes")
    protected Single<DnpEventProcessorRx> buildEventProcessor(ScanRecord scanRecord,
                                                              JsonObject configMapAsJsonObject,
                                                              DnpEventHandlerRx handler) {
        return setupEventProcessorBuilder(configMapAsJsonObject, handler)
                .withScanRecord(scanRecord)
                .buildRx(parent.moduleContext.getPrefix());
    }

    /**
     * Builds the event processor.
     *
     * @param configMapAsJsonObject map of config
     * @param handler               event handler being registered
     * @return Event Processor
     */
    @SuppressWarnings("rawtypes")
    protected DnpEventProcessorBuilder setupEventProcessorBuilder(JsonObject configMapAsJsonObject,
                                                                  DnpEventHandlerRx handler) {
        return new DnpEventProcessorBuilder()
                .withEventHandler(handler)
                .withVertx(getVertex())
                .withModuleConfig(configMapAsJsonObject)
                .withModuleContext(parent.moduleContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withVaultKeyLoader(parent.vaultKeyLoader)
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                .withJsContextPoolSupplier(parent.getContextPoolConductor()::getPoolForHandler)
                .withPolicyVerifier(parent.getPolicyVerifier())
                .withPrefixLookupManagerVertex(parent.getPrefixLookupManager());
    }

    /**
     * Registers an event processor.
     *
     * @param processor Event processor being registered
     * @return Status of registration
     */
    protected Completable registerCommonEventProcessor(TLEventProcessor processor) {
        return processor.register(startupContext)
                .doOnComplete(() -> eventProcessors.add(processor))
                .doOnError(ex -> defaultLogger.error("Failed to register " + getType() + " event processor", ex))
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }

    /**
     * Checks if there are condition handlers.
     *
     * @param helper Contains java condition handler map
     * @return true if no conditions anywhere
     */
    protected boolean conditionMapsEmpty(CommonEventHandlerHelper helper) {
        return helper.getConditions().isEmpty();
    }

    /**
     * Checks if there are transition handlers.
     *
     * @param helper Contains java transition handler map
     * @return true if no transitions anywhere
     */
    protected boolean transitionMapsEmpty(CommonEventHandlerHelper helper) {
        return helper.getTransitions().isEmpty();
    }
}
