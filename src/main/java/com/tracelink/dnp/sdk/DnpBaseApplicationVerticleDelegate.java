package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;

import java.util.List;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.AccessControlUtils.initModuleAccessControlContext;

abstract class DnpBaseApplicationVerticleDelegate extends InternalDelegate {
    TLContext startupContext;
    protected List<TLApplicationModuleHolder> appModuleHolders = Lists.newArrayList();
    protected List<TLEventProcessor> eventProcessors = Lists.newArrayList();
    protected List<TLMessageProcessor> messageProcessors = Lists.newArrayList();
    private final TLMessagePipelineManager messagePipelineManager;

    DnpBaseApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
        ProducerRegistry.getInstance().init(getVertex());
        MPFConfigRetrieverRegistry.getInstance().init(getVertex());
        MPFMessagePipelineManagerRegistry.getInstance().init(parent.moduleContext, parent.baseLogger, getVertex());
        messagePipelineManager = MPFMessagePipelineManagerRegistry.getInstance().getTlMessagePipelineManager();
    }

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
     * @param moduleContext  - Module context
     * @param scannerResults - Scan result that carry event handlers, message handlers, and application modules
     * @return Completable
     */
    @Override
    protected Completable registerHandlersAndAppModules(ModuleContext moduleContext,
                                                        TLAppScannerResults scannerResults) {

        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        String errMsg = "Error While registering {} with {}";

        return registerApplicationModules(moduleContext, scannerResults.getAppModules())
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "modules", err))
                .doOnComplete(() -> initModuleAccessControlContext(moduleContext, appModuleHolders))
                .andThen(Maybe.defer(() -> createStartupContext(moduleContext, config)))
                .doOnSuccess(ctx -> startupContext = ctx)
                .doOnError(err -> defaultLogger.error("Failed to build startupContext", err))
                .ignoreElement()
                .andThen(Completable.defer(() -> registerEventHandlers(config, scannerResults.getEventHandlers())))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "event handlers", err))
                .andThen(Completable.defer(() -> registerMessageHandlers(config, scannerResults.getMessageHandlers())))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "message handlers", err))
                .andThen(Completable.defer(() -> postRegistration(moduleContext, scannerResults)))
                .doOnError(err -> defaultLogger.error(errMsg, getType(), "post registration handlers", err));
    }

    private Completable registerApplicationModules(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return Single.just(scanRecords)
                .flatMapCompletable(records -> Observable.fromIterable(records)
                        .flatMapCompletable(record -> createModule(record)
                                .doOnSuccess(appModuleHolders::add)
                                .ignoreElement()
                                // Ignore error if module fails to register
                                .onErrorComplete()))
                .doOnComplete(() ->
                        defaultLogger.debug("Registered {} {} Application Modules for module {}",
                                appModuleHolders.size(), getType(), moduleContext.getModuleName()));
    }

    protected abstract Single<TLApplicationModuleHolder> createModule(ScanRecord scanRecord);

    protected abstract Maybe<TLContext> createStartupContext(ModuleContext moduleContext, JsonObject config);

    private Completable registerEventHandlers(JsonObject config, List<ScanRecord> scanRecords) {
        return Single.just(scanRecords)
                .flatMapCompletable(records -> Observable.fromIterable(records)
                        .flatMapCompletable(record -> createEventProcessor(record, config)
                                .doOnSuccess(eventProcessors::add)
                                .flatMapCompletable(processor -> processor.register(startupContext)
                                        .doOnComplete(() -> defaultLogger.info("Registered {} event handler {}",
                                                getType(), processor.getInput())))
                                .doOnError(ex -> defaultLogger.error("Failed to register " + getType()
                                        + " event handler", ex))
                                .onErrorComplete()))
                .doOnComplete(() -> defaultLogger.info("Total {} Event Handlers registered: {}",
                        getType(), eventProcessors.size()));
    }

    protected abstract Single<TLEventProcessor> createEventProcessor(ScanRecord scanRecord, JsonObject config);

    private Completable registerMessageHandlers(JsonObject config, List<ScanRecord> scanRecords) {
        return Single.just(scanRecords)
                .flatMapCompletable(records -> Observable.fromIterable(records)
                        .flatMapCompletable(record -> createMessageProcessor(record, config)
                                .doOnSuccess(messageProcessors::add)
                                .flatMapCompletable(processor -> processor.register(startupContext)
                                        .doOnComplete(() -> defaultLogger.info("Registered {} message handler {}",
                                                getType(), processor.getName())))
                                .doOnError(ex -> defaultLogger.error("Failed to register " + getType()
                                        + " message handler", ex))
                                .onErrorComplete()))
                .doOnComplete(() -> defaultLogger.info("Total {} Message Handlers registered: {}",
                        getType(), messageProcessors.size()));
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
    protected Completable postRegistration(ModuleContext moduleContext, TLAppScannerResults scannerResults) {
        return Completable.complete();
    }

    @Override
    Completable startMessagePipelineManager(ModuleContext moduleContext, TLAppScannerResults scannerResults) {

        if (CollectionUtils.isEmpty(scannerResults.getMessageHandlers())) {
            // No message handler scanned, no need to start message pipeline manager
            return Completable.complete();
        } else {
            return messagePipelineManager.start()
                    .doOnError(err -> defaultLogger.error("Fail to start message pipeline manager", err))
                    .doOnComplete(() -> defaultLogger.info("Successfully start the message pipeline"));
        }
    }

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
