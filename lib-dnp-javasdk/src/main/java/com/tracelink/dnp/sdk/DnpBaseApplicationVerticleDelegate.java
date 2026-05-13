package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.appregister.ModuleScanRecord;
import com.tracelink.dnp.sdk.appregister.ProxyEventScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFPartitionGroupInfoRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.extensible.CustomPersisterRegistryInitializer;
import com.tracelink.dnp.sdk.context.worldview.extensible.CustomPersisterRegistry;
import com.tracelink.dnp.sdk.handlers.conditions.CommonConditionEventHandler;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.proxy.ProxyEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.DnpMessageProcessorBuilderBase;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.documenttype.WorldviewDocumentObjectTypeHandlerV1;
import com.tracelink.dnp.sdk.handlers.messages.v2.error.TLDefaultMpfErrorHandler;
import com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TWRErrorRoutingHandler;
import com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TransactionWorkflowRuntimeMainHandlerV1;
import com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TransactionWorkflowRuntimeTransitionHandlerV1;
import com.tracelink.dnp.sdk.handlers.transitions.CommonTransitionEventHandler;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.models.ProxyEvent;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.module.TLApplicationModuleHelper;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.sdk.utils.TransitionKey;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TWR_ERROR_ROUTING_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.AccessControlUtils.initModuleAccessControlContext;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_TRANSACTION_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TRANSACTION_WORKFLOW_MESSAGE_SERVICE;

@SuppressWarnings("UnstableApiUsage")
abstract class DnpBaseApplicationVerticleDelegate extends InternalDelegate {
    TLContext startupContext;
    private final TLMessagePipelineManager messagePipelineManager;
    private static final int HANDLER_REGISTER_PARALLELISM = 4;

    DnpBaseApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
        MPFRedisClient.getInstance().init(getVertex(), parent.baseLogger);
        MPFConfigRetriever.getInstance().init(getVertex());
        MPFPartitionGroupInfoRetriever.getInstance().init(getVertex());
        MPFPayloadScanner.init(parent.moduleContext);
        MPFKafkaProducer.init(getVertex(), parent.moduleContext);
        parent.getPipelineManagerRegistry().addPipelineManagerForApp(parent.moduleContext, parent.baseLogger,
                getVertex(), parent.getMessageHandlerRegistry());
        messagePipelineManager = parent.getPipelineManagerRegistry()
                .getTlMessagePipelineManager(parent.moduleContext.getApplicationName());
    }

    HeadersInternalRequestHeaderV2 createStartupHeaders(ModuleContext moduleContext,
                                                        JsonObject configMapAsJsonObject) {
        String ownerId = configMapAsJsonObject.getString("initialOwner");
        var headerContext = new HeaderContextV2()
                .withAppName(moduleContext.getApplicationName())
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
                .andThen(Completable.defer(() -> Observable.fromIterable(appModules)
                        .flatMapCompletable(module -> createStartupContext(parent.moduleContext,
                                config, createModuleLogger(module, "configChange"))
                                .flatMapCompletable(ctx -> module.holder().onConfigChange(ctx)))));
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

        return Completable.fromAction(() -> initCustomPersisterRegistry(moduleContext, scannerResults))
                .andThen(registerApplicationModules(moduleContext, scannerResults.getAppModules()))
                .doOnError(err -> logRegisterError("modules", err))
                .doOnComplete(() -> initModuleAccessControlContext(moduleContext, appModules))
                .andThen(Maybe.defer(() -> createStartupContext(moduleContext, config)))
                .doOnError(err -> defaultLogger.error("Failed to build startupContext", err))
                .flatMapCompletable(ctx -> {
                    startupContext = ctx;
                    messagePipelineManager.setTLContext(startupContext);
                    MPFConfigRetriever.getInstance().setTlContext(startupContext);
                    if (ctx instanceof DnpContextRx) {
                        return FeatureToggleClient.initialize((DnpContextRx) ctx);
                    } else if (ctx instanceof DnpContext) {
                        return FeatureToggleClient.initialize((DnpContext) ctx).toCompletable();
                    } else if (ctx instanceof DnpContextJs) {
                        return FeatureToggleClient.initialize(((DnpContextJs) ctx).contextRx());
                    } else {
                        return Completable.error(new RuntimeException(
                                String.format("Unknown Context type: %s. It should be one of: %s, %s or %s",
                                        ctx.getClass().getName(), DnpContextRx.class.getName(),
                                        DnpContext.class.getName(), DnpContextJs.class.getName())));
                    }
                }).doOnComplete(() -> MPFConfigRetriever.getInstance().startFeatureFlagRefreshIfNeeded())
                .andThen(Completable.defer(() -> loadSchemasToCacheRepo(moduleContext, scannerResults).ignoreElement()))
                .andThen(Completable.defer(() -> registerEventHandlers(config, scannerResults.getEventHandlers())))
                .doOnError(err -> logRegisterError("event handlers", err))
                .andThen(Completable.defer(() -> registerProxyEventHandlers(config, scannerResults.getProxyHandlers())))
                .doOnError(err -> logRegisterError("proxy event handlers", err))
                .andThen(Completable.defer(() ->
                        registerMessageHandlers(moduleContext.getApplicationName(),
                        config, scannerResults.getMessageHandlers())))
                .doOnError(err -> logRegisterError("message handlers", err))
                .andThen(Completable.defer(() -> registerErrorMessageHandlers(config,
                        scannerResults.getErrorMessageHandlers())))
                .doOnError(err -> logRegisterError("error message handlers", err))
                .andThen(Completable.defer(() -> registerConditionTransitions(moduleContext, scannerResults)))
                .doOnError(err -> logRegisterError("condition/transition handlers", err))
                .andThen(Completable.defer(() -> MPFKafkaProducer.getInstance().createKafkaProducer()))
                .andThen(Completable.defer(() -> postRegistration(moduleContext, scannerResults)))
                .doOnError(err -> logRegisterError("post registration", err))
                .doOnComplete(() -> defaultLogger.info("Finished registering application module and handlers"));
    }

    /**
     * Initializes the module-scoped custom persister registry from the scanned
     * module definition.
     *
     * @param moduleContext the module being registered
     * @param scannerResults the scanner results containing the module scan record
     */
    protected void initCustomPersisterRegistry(ModuleContext moduleContext, TLAppScannerResults scannerResults) {
        if (ModuleCollection.getItem(moduleContext, CustomPersisterRegistry.class) != null) {
            defaultLogger.debug("Custom persister registry already initialized for module {}",
                    moduleContext.getModuleName());
            return;
        }

        var moduleInformation = (scannerResults == null ? new TLAppScannerResults() :
                scannerResults).getAppModules().stream()
                .filter(ModuleScanRecord.class::isInstance)
                .map(ModuleScanRecord.class::cast)
                .map(ModuleScanRecord::getModuleAnnotation)
                .findFirst()
                .orElse(null);

        int customPersisterCount = moduleInformation == null || moduleInformation.getCustomPersisters() == null
                ? 0 : moduleInformation.getCustomPersisters().size();
        defaultLogger.debug("Initializing custom persister registry for module {} with {} configured persister(s)",
                moduleContext.getModuleName(), customPersisterCount);

        new CustomPersisterRegistryInitializer(defaultLogger)
                .initialize(moduleContext, moduleInformation, parent.getApplicationCoordinator());
    }

    private void logRegisterError(String msgSuffix, Throwable err) {
        String msg = String.format("Error while registering %s with %s", getType(), msgSuffix);
        defaultLogger.error(msg, err);
    }

    private Completable registerApplicationModules(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        var registry = parent.getCircuitBreakerRegistry();
        return Flowable.fromIterable(scanRecords)
                .flatMapCompletable(record -> createModule(record)
                        .map(holder -> new TLApplicationModuleHelper(moduleContext, registry, holder, defaultLogger))
                        .doOnSuccess(e -> appModules.add(e))
                        .doOnError(err -> defaultLogger.error("Error While Creating Module Holder Record", err))
                        .ignoreElement()
                        // Ignore error if module fails to register
                        .onErrorComplete())
                .doOnComplete(() ->
                        defaultLogger.debug("Registered {} {} Application Modules for module {}",
                                appModules.size(), getType(), moduleContext.getModuleName()));
    }

    protected abstract Single<TLApplicationModuleHolder> createModule(ScanRecord scanRecord);

    protected Maybe<TLContext> createStartupContext(ModuleContext moduleContext, JsonObject config) {
        return createStartupContext(moduleContext, config, defaultLogger);
    }

    protected abstract Maybe<TLContext> createStartupContext(ModuleContext moduleContext,
                                                             JsonObject config,
                                                             ContextLogger logger);

    private Completable registerEventHandlers(JsonObject config, List<ScanRecord> scanRecords) {
        TitleBanner.logSection(defaultLogger, "REGISTER EVENT HANDLERS");
        return Flowable.fromIterable(scanRecords)
                .parallel(HANDLER_REGISTER_PARALLELISM)
                .runOn(Schedulers.io())
                .flatMap(record -> createEventProcessor(record, config)
                        .doOnSuccess(eventProcessors::add)
                        .doOnSuccess(proc -> defaultLogger.debug("Created {} event handler [{}]",
                                getType(), proc.getInput()))
                        .doOnError(ex -> defaultLogger.error("Failed to create " + getType()
                                + " event handler", ex))
                        .toFlowable())
                .sequential()
                .doOnComplete(() -> defaultLogger.info("Total {} Event Handlers registered: {}",
                        getType(), eventProcessors.size()))
                .ignoreElements();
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
                        .ignoreElement())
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

    private Completable registerMessageHandlers(String appName,
                                                JsonObject config,
                                                List<ScanRecord> scanRecords) {
        TitleBanner.logSection(defaultLogger, "REGISTER MESSAGE HANDLERS");
        return Flowable.fromIterable(scanRecords)
                .parallel(HANDLER_REGISTER_PARALLELISM)
                .runOn(Schedulers.io())
                .filter(record -> {
                    MessageHandler handler = ((MessageScanRecord) record).getHandlerInfo();
                    boolean doRegister = true;
                    if (handler.getHandlerVersion() == 1) {
                        defaultLogger.warn("V1 message handlers are no longer supported and should be removed from "
                                + "your code base. V1 Handler message type: {} and message service {}",
                                handler.getHandlerType(), handler.getMessageService());
                        doRegister = false;
                    }
                    return doRegister;
                })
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
                .andThen(Completable.defer(() -> registerTransactionWorkflowHandlers(config)))
                .andThen(Completable.defer(() -> registerWorldviewMessageHandlers(config, scanRecords)));
    }

    /**
     * Registers message flow handlers if there are message flow services available.
     *
     * @param config - config JSON
     * @return Completable
     */
    protected Completable registerTransactionWorkflowHandlers(JsonObject config) {
        return doesApplicationHaveTransactionRuntimeService(
                RedisClientHolder.getInstance(), parent.moduleContext.getApplicationName())
                .flatMapCompletable(doesAppHaveMessageService -> {
                    if (doesAppHaveMessageService) {
                        return registerTransactionMainRuntimeHandler(config)
                                .andThen(Completable.defer(() ->
                                        registerTransactionTransitionRuntimeHandler(config)))
                                .andThen(Completable.defer(() ->
                                        registerTwrErrorRoutingHandler(config)));
                    } else {
                        return Completable.complete();
                    }
                });
    }

    /**
     * Registers the Worldview Document Object message handler and its processor,
     * if the Document Object service is available for the application.
     *
     * @param config      the configuration JSON
     * @param scanRecords the list of scan records to update
     * @return a Completable indicating registration completion
     */
    protected Completable registerWorldviewMessageHandlers(JsonObject config,
                                                           List<ScanRecord> scanRecords) {
        String serviceName = parent.moduleContext.getApplicationName()
                + ":" + parent.moduleContext.getApplicationName()
                + "-document-object-service";
        defaultLogger.debug("registerWorldviewMessageHandlers: mpfDocumentObjectServiceName: {}", serviceName);

        return MPFConfigRetriever.getInstance()
                .getConfigForMessageService(serviceName)
                .flatMapCompletable(serviceExists ->
                        registerWorldviewDocumentObjectTypeMessageHandler(config, scanRecords, serviceName)
                )
                .onErrorResumeNext(err -> {
                    if (err instanceof MPFBadRequestException
                            && err.getCause() instanceof KeyNotFoundException) {
                        defaultLogger.debug("Document object service not found in Redis. "
                                        + "Service name: {}, skipping handler registration for application: {}",
                                serviceName, parent.moduleContext.getApplicationName());
                        return Completable.complete();
                    }

                    String errorMsg = String.format("Error retrieving document object service from Redis. "
                            + "Service name: %s, application: %s",
                            serviceName, parent.moduleContext.getApplicationName());

                    defaultLogger.error(errorMsg, err);
                    return Completable.error(new InternalServerErrorException(errorMsg, err));
                });
    }

    /**
     * Registers the Worldview Document Object Type message handler and processor.
     *
     * @param config      the configuration JSON
     * @param scanRecords the list of scan records to update
     * @return a Completable indicating registration completion
     */
    private Completable registerWorldviewDocumentObjectTypeMessageHandler(JsonObject config,
                                                                          List<ScanRecord> scanRecords,
                                                                          String serviceName) {
        defaultLogger.debug("Registering Worldview DocumentObjectType MessageHandler for serviceName:{}",
                serviceName);

        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("decider");
        messageHandler.setMessageType(GlobalConstants.MPF_WORLDVIEW_DOCUMENT_OBJECT_MESSAGE_TYPE);
        messageHandler.setMessageService(serviceName);
        messageHandler.setHandlerStyle(HandlerStyle.RX);
        messageHandler.setHandlerVersion(2);
        messageHandler.setDisableTranslation(false);

        MessageScanRecord scanRecord = new MessageScanRecord(messageHandler);
        // Add to scan records to ensure consistent downstream handling
        scanRecords.add(scanRecord);

        return DnpMessageProcessorBuilderBase
                .createMessageProcessorBuilder(new WorldviewDocumentObjectTypeHandlerV1())
                .withVertx(getVertex())
                .withModuleConfig(config)
                .withModuleContext(parent.moduleContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withApplicationCoordinator(parent.getApplicationCoordinator())
                .withScanRecord(scanRecord)
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                .withIsDefaultHandler(true)
                .withPipelineManager(parent.getPipelineManagerRegistry()
                        .getTlMessagePipelineManager(parent.moduleContext.getApplicationName()))
                .buildRx()
                .flatMapCompletable(processor ->
                        processor.register(startupContext, parent.getMessageHandlerRegistry())
                                .doOnComplete(() -> messageProcessors.add(processor)))
                .doOnComplete(() ->
                        defaultLogger.debug("Registered Worldview DocumentObjectType MessageHandler"));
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
                .parallel(HANDLER_REGISTER_PARALLELISM)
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
                .withApplicationCoordinator(parent.getApplicationCoordinator())
                .withScanRecord(new MessageScanRecord(messageHandler))
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                .withIsDefaultHandler(true)
                .withPipelineManager(parent.getPipelineManagerRegistry()
                        .getTlMessagePipelineManager(parent.moduleContext.getApplicationName()))
                .buildRx().flatMapCompletable(proc -> proc.register(startupContext, parent.getMessageHandlerRegistry())
                            .doOnComplete(() -> errorMessageProcessors.add(proc)))
                .doOnComplete(() -> defaultLogger.info("Registered Default Error Message Handler"));
    }

    /**
     * Register the Transaction runtime main message handler, if a transaction workflow is configured.
     *
     * @param config Config JSON
     * @return Completable when handler is registered
     */
    private Completable registerTransactionMainRuntimeHandler(JsonObject config) {
        defaultLogger.info("Registering Transaction Runtime Main Handler");
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("transaction");
        messageHandler.setMessageType(MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE);
        messageHandler.setMessageService(DEFAULT_TRANSACTION_SERVICE);
        messageHandler.setHandlerStyle(HandlerStyle.RX);
        messageHandler.setHandlerVersion(2);
        messageHandler.setDisableTranslation(false);
        return DnpMessageProcessorBuilderBase.createMessageProcessorBuilder(
                        new TransactionWorkflowRuntimeMainHandlerV1().withRedisClient(
                                RedisClientHolder.getInstance()))
                .withVertx(getVertex())
                .withModuleConfig(config)
                .withModuleContext(parent.moduleContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withApplicationCoordinator(parent.getApplicationCoordinator())
                .withScanRecord(new MessageScanRecord(messageHandler))
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                .withIsDefaultHandler(true)
                .withPipelineManager(parent.getPipelineManagerRegistry()
                        .getTlMessagePipelineManager(parent.moduleContext.getApplicationName()))
                .buildRx()
                .flatMapCompletable(proc -> proc.register(startupContext,
                                parent.getMessageHandlerRegistry())
                        .doOnComplete(() -> messageProcessors.add(proc)))
                .doOnComplete(() -> defaultLogger
                        .info("Registered Transaction Runtime Main Handler"));
    }

    /**
     * Checks redis for message flow message services connected to application.
     *
     * @param redisClient - redis client
     * @param applicationName - application name
     * @return true, if message service found, false otherwise
     */
    private Single<Boolean> doesApplicationHaveTransactionRuntimeService(
            RedisClient redisClient, String applicationName) {
        defaultLogger.debug("Checking message services for " + applicationName);
        return redisClient.rxGetHashFieldValue("GLOBAL_MESSAGE_FLOW_SERVICES", applicationName)
                .map(StringUtils::isNotBlank)
                .onErrorResumeNext(err -> {
                    if (!(err instanceof KeyNotFoundException)) {
                        defaultLogger.error("Error encountered retrieving message flow services from redis, "
                                + "skipping message flow handler registration for application: "
                                + applicationName, err);
                    }
                    return Single.just(false);
                });
    }

    /**
     * Register the Transaction runtime transition message handler, if a transaction workflow is configured.
     *
     * @param config Config JSON
     * @return Completable when handler is registered
     */
    private Completable registerTransactionTransitionRuntimeHandler(JsonObject config) {
        defaultLogger.info("Registering Transaction Runtime Transition Handler");
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("transaction");
        messageHandler.setMessageType(MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE);
        messageHandler.setMessageService(TRANSACTION_WORKFLOW_MESSAGE_SERVICE);
        messageHandler.setHandlerStyle(HandlerStyle.RX);
        messageHandler.setHandlerVersion(2);
        messageHandler.setDisableTranslation(false);
        return DnpMessageProcessorBuilderBase.createMessageProcessorBuilder(
                new TransactionWorkflowRuntimeTransitionHandlerV1().withRedisClient(
                        RedisClientHolder.getInstance()))
                .withVertx(getVertex())
                .withModuleConfig(config)
                .withModuleContext(parent.moduleContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withApplicationCoordinator(parent.getApplicationCoordinator())
                .withScanRecord(new MessageScanRecord(messageHandler))
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                .withIsDefaultHandler(true)
                .withPipelineManager(parent.getPipelineManagerRegistry()
                        .getTlMessagePipelineManager(parent.moduleContext.getApplicationName()))
                .buildRx()
                .flatMapCompletable(proc -> proc.register(startupContext, parent.getMessageHandlerRegistry())
                        .doOnComplete(() -> messageProcessors.add(proc)))
                .doOnComplete(() -> defaultLogger.info("Registered Transaction Runtime Transition Handler"));
    }

    private Completable registerTwrErrorRoutingHandler(JsonObject config) {
        defaultLogger.info("Registering Twr error routing Handler");
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("decider");
        messageHandler.setMessageType(MPF_TWR_ERROR_ROUTING_MESSAGE_TYPE);
        messageHandler.setMessageService(DEFAULT_TRANSACTION_SERVICE);
        messageHandler.setHandlerStyle(HandlerStyle.RX);
        messageHandler.setHandlerVersion(2);
        messageHandler.setDisableTranslation(false);
        return DnpMessageProcessorBuilderBase.createMessageProcessorBuilder(
                        new TWRErrorRoutingHandler())
                .withVertx(getVertex())
                .withModuleConfig(config)
                .withModuleContext(parent.moduleContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withApplicationCoordinator(parent.getApplicationCoordinator())
                .withScanRecord(new MessageScanRecord(messageHandler))
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                .withIsDefaultHandler(true)
                .withPipelineManager(parent.getPipelineManagerRegistry()
                        .getTlMessagePipelineManager(parent.moduleContext.getApplicationName()))
                .buildRx()
                .flatMapCompletable(proc -> proc.register(startupContext, parent.getMessageHandlerRegistry())
                        .doOnComplete(() -> messageProcessors.add(proc)))
                .doOnComplete(() -> defaultLogger.info("Registered TWRErrorRouting handler Handler"));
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
        defaultLogger.debug("startMessagePipelineManager MessageHandlers Count:{} and MessageHandlers:{}",
                scannerResults.getMessageHandlers().size(), scannerResults.getMessageHandlers());
        return CollectionUtils.isEmpty(scannerResults.getMessageHandlers())
                || PropertiesUtils.disableLocalMessageHandlers()
                ? Completable.complete()
                : messagePipelineManager.start(parent.createContextReqsCarrier(), moduleContext.getApplicationName())
                .doOnError(err -> defaultLogger.error("Fail to start message pipeline manager", err));
    }

    @Override
    Completable onStartup() {
        return startApplicationModules()
                .andThen(Completable.defer(this::activateEventHandlers));
    }

    private Completable startApplicationModules() {
        if (CollectionUtils.isEmpty(appModules)) {
            defaultLogger.info("No {} application modules found to start", getType());
            return Completable.complete();
        }

        var appStarters = appModules.stream()
                .peek(module -> defaultLogger.info("Starting {}", module.toString()))
                .map(this::startModule)
                .collect(Collectors.toList());

        return Completable.merge(appStarters)
                .doOnComplete(() -> defaultLogger.info("Successfully started all {} application modules", getType()));
    }

    private Completable activateEventHandlers() {
        return Flowable.fromIterable(eventProcessors)
                .parallel(HANDLER_REGISTER_PARALLELISM)
                .runOn(Schedulers.io())
                .flatMap(proc -> proc.register(startupContext)
                        .toFlowable())
                .sequential()
                .doOnComplete(() -> defaultLogger.info("Total {} Event Handlers activated: {}",
                        getType(), eventProcessors.size()))
                .ignoreElements();
    }

    @Override
    Completable onStop() {
        if (!appModules.isEmpty() && startupContext != null) {
            return Observable.fromIterable(appModules)
                    .doOnNext(moduleHolder -> defaultLogger.info("Stopping {}", moduleHolder.toString()))
                    .flatMapCompletable(this::stopModule)
                    .andThen(Completable.fromAction(() -> {
                        defaultLogger.info("Successfully stopped all ({}) {} application modules",
                                appModules.size(), getType());
                        appModules.clear();
                    }))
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
        var unregisterProcessors = List.of(
                unregisterEventProcessors(),
                unregisterMessageProcessors(),
                unregisterErrorMessageProcessors());

        return Completable.mergeDelayError(unregisterProcessors)
                .observeOn(Schedulers.io());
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
                            errorMessageProcessors.size(), getType());
                    errorMessageProcessors.clear();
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
                });
    }

    private Completable startModule(TLApplicationModuleHelper module) {
        Function<String, Maybe<TLContext>> contextCreator = getContextCreator(module);
        return module.start(contextCreator)
                .doOnComplete(() -> parent.applicationContext.getHealthCheckMonitor()
                        .addName(module.getHealthCheckName()));
    }

    private Completable stopModule(TLApplicationModuleHelper module) {
        Function<String, Maybe<TLContext>> contextCreator = getContextCreator(module);
        return module.stop(contextCreator)
                .doOnEvent(ex -> parent.applicationContext.getHealthCheckMonitor()
                        .removeName(module.getHealthCheckName()));
    }

    private Function<String, Maybe<TLContext>> getContextCreator(TLApplicationModuleHelper module) {
        ModuleContext moduleContext = parent.moduleContext;
        return (eventName) ->
                createStartupContext(moduleContext,
                        JsonObject.of(moduleContext.getConfigMap()),
                        createModuleLogger(module, eventName));
    }

    private ContextLogger createModuleLogger(TLApplicationModuleHelper module, String eventName) {
        LogLicensePlate licensePlate = new LogLicensePlate(defaultLogger.getLicensePlate());
        return Utils.createLogger(GlobalConstants.STARTUP_DATASPACE, eventName, GlobalConstants.LOGGER_OWNER_ID,
                module.holder().loggerName(), licensePlate.generateChildLicensePlate(), parent.moduleContext);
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
                .withApplicationCoordinator(parent.getApplicationCoordinator())
                .withVaultKeyLoader(parent.vaultKeyLoader)
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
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
