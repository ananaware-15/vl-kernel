package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.annotations.ScanResultHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.handlers.conditions.CommonConditionEventHandler;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.transitions.CommonTransitionEventHandler;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.rx.DnpApplicationModuleHolderRx;
import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;
import com.tracelink.dnp.utils.parser.JsonObject;

import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

final class DnpApplicationVerticleDelegateRx extends DnpBaseApplicationVerticleDelegate {
    DnpApplicationVerticleDelegateRx(TLApplicationVerticle parent) {
        super(parent);
        //All singletons, caches specific to this type are initialized here
        // and uninitialized in rxUnRegisterConsumers method
        TLDBDelegatorsCache.getInstance().init(getVertex());
    }

    @Override
    protected Type getType() {
        return Type.DnpRx;
    }

    @Override
    protected Maybe<TLContext> createStartupContext(ModuleContext moduleContext, JsonObject configMapAsJsonObject) {
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(getVertex())
                .withConfig(configMapAsJsonObject)
                .withLogger(defaultLogger)
                .withHeader(createStartupHeaders(moduleContext, configMapAsJsonObject))
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(parent.getVaultKeyLoader())
                .withOpaClient(parent.getOpaClient())
                .withPolicyLoader(parent.getPolicyLoader())
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                .buildRx();
    }

    @Override
    Single<TLEventProcessor> createProcessor(Class clazz, JsonObject configMapAsJsonObject) {
        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .map(DnpEventHandlerRx.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "The class " + clazz.getSimpleName() + " is not a valid event handler", ex))
                .flatMap(handler -> buildDnpProcessor(configMapAsJsonObject, handler));
                                .withOpaClient(parent.getOpaClient())
                                .withPolicyLoader(parent.getPolicyLoader())
                                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
    }

    /**
     * createMessageProcessor implementation for DnpApplicationVerticleDelegateRx
     *
     * @param clazz                 - Class with message handler annotations
     * @param configMapAsJsonObject - module config
     * @return Single of TLMessageProcessor
     */
    @Override
    Single<TLMessageProcessor> createMessageProcessor(Class clazz, JsonObject configMapAsJsonObject) {
        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .flatMap(messageHandler ->
                        new DnpMessageProcessorBuilder()
                                .withMessageHandler(messageHandler)
                                .withVertx(getVertex())
                                .withModuleConfig(configMapAsJsonObject)
                                .withThreadPool(parent.messageHandlersThreadPool)
                                .withModuleContext(parent.moduleContext)
                                .withLicensePlate(defaultLogger.getLicensePlate())
                                .buildRx());
    }

    @Override
    protected Single<TLApplicationModuleHolder> createModule(Class clazz) {
        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .map(DnpApplicationModuleRx.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "The class " + clazz.getSimpleName() + " is not a valid application module", ex))
                .map(DnpApplicationModuleHolderRx::new);
    }

    @Override
    Completable rxUnRegisterConsumers() {
        return getModuleContext()
                //removing tldb client from cache
                .doOnSuccess(mdCtx ->
                        TLDBDelegatorsCache.getInstance().removeClientsForApp(mdCtx.getAppName()))
                .doOnSuccess(mdCtx ->
                        defaultLogger.info("Application {} successfully removed tldb client from cache ... ",
                                mdCtx.getAppName()))
                .flatMapCompletable(mdCtx -> super.rxUnRegisterConsumers());
    }

    @Override
    protected Completable postRegistration(ModuleContext moduleContext, ScanResultHelper scanResultHelper) {
        JsonObject configMapAsJsonObject = JsonObject.of(moduleContext.getConfigMap());
        CommonEventHandlerHelper commonEventHelper = getCommonEventHelper(scanResultHelper);
        return registerCommonEventHandlers(configMapAsJsonObject, commonEventHelper);
    }

    /**
     * Builds a common event helper from the various objects required for common handlers.
     *
     * @param scanResultHelper Contains objects needed to instantiate common helpers
     * @return object with packed information
     */
    private CommonEventHandlerHelper getCommonEventHelper(ScanResultHelper scanResultHelper) {
        return scanResultHelper.getCommonHandlerInfo()
                .getOrDefault(this.getClass(), new CommonEventHandlerHelper());
    }

    /**
     * Registers a copy of every common event handler not specific to the module.
     *
     * @param configMapAsJsonObject module config
     * @param commonHelper          Contains objects needed to instantiate common helpers
     * @return Completable for registration
     */
    private Completable registerCommonEventHandlers(JsonObject configMapAsJsonObject,
                                                    CommonEventHandlerHelper commonHelper) {
        return createConditionProcessor(configMapAsJsonObject, commonHelper)
                .andThen(createTransitionProcessor(configMapAsJsonObject, commonHelper));

    }

    /**
     * Creates a processor for Condition handlers.
     *
     * @param configMapAsJsonObject map of config
     * @param helper                Common Event Handler Helper
     * @return Event Processor
     */
    private Completable createConditionProcessor(JsonObject configMapAsJsonObject,
                                                 CommonEventHandlerHelper helper) {
        return helper.getConditions().isEmpty() ? Completable.complete()
                : Single.fromCallable(() -> new CommonConditionEventHandler(helper.getConditions()))
                .map(DnpEventHandlerRx.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "This not a valid condition event handler", ex))
                .flatMap(handler -> buildDnpProcessor(configMapAsJsonObject, handler))
                .flatMapCompletable(this::registerProcessor);
    }

    /**
     * Creates a processor for Condition handlers.
     *
     * @param configMapAsJsonObject map of config
     * @param helper                Common Event Handler Helper
     * @return Event Processor
     */
    private Completable createTransitionProcessor(JsonObject configMapAsJsonObject,
                                                  CommonEventHandlerHelper helper) {
        return helper.getTransitions().isEmpty() ? Completable.complete()
                : Single.fromCallable(() -> new CommonTransitionEventHandler(helper.getTransitions()))
                .map(DnpEventHandlerRx.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "This not a valid transition event handler", ex))
                .flatMap(handler -> buildDnpProcessor(configMapAsJsonObject, handler))
                .flatMapCompletable(this::registerProcessor);
    }

    /**
     * Takes a handler and registers the appropriate processor.
     *
     * @param configMapAsJsonObject map of config
     * @param handler               event handler being registered
     * @return Event Processor
     */
    private Single<DnpEventProcessorRx> buildDnpProcessor(JsonObject configMapAsJsonObject, DnpEventHandlerRx handler) {
        return new DnpEventProcessorBuilder()
                .withEventHandler(handler)
                .withVertx(getVertex())
                .withModuleConfig(configMapAsJsonObject)
                .withModuleContext(parent.moduleContext)
                .withThreadPool(TLBaseVerticle.threadPool)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withVaultKeyLoader(parent.vaultKeyLoader)
                .buildRx(parent.moduleContext.getPrefix());
    }

    /**
     * Registers an event processor.
     *
     * @param processor Event processor being registered
     * @return Status of registration
     */
    private Completable registerProcessor(TLEventProcessor processor) {
        return processor.register(startupContext)
                .doOnError(ex -> defaultLogger.error("failed to register " + getType()
                        + " event handler, error: ", ex))
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }
}
