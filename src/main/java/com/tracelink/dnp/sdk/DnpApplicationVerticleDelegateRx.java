package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientsRxCache;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.rx.DnpApplicationModuleHolderRx;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;

final class DnpApplicationVerticleDelegateRx extends DnpBaseApplicationVerticleDelegate {
    DnpApplicationVerticleDelegateRx(TLApplicationVerticle parent) {
        super(parent);
        //All singletons, caches specific to this type are initialized here
        // and uninitialized in rxUnRegisterConsumers method
        TLDBClientsRxCache.getInstance().init(getVertex());
        ProducerRegistry.getInstance().init(getVertex());
        MPFConfigRetrieverRegistry.getInstance().init(getVertex());
        MPFMessagePipelineManagerRegistry.getInstance().init(parent.moduleContext, parent.baseLogger, getVertex());
    }

    @Override
    protected Type getType() {
        return Type.DnpRx;
    }

    @Override
    protected TLContext createStartupContext(ModuleContext moduleContext, JsonObject configMapAsJsonObject) {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withDataspace(configMapAsJsonObject.getString("initialInternalDataSpace"));
        headers.getContext().setAppName(moduleContext.getAppName());
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(getVertex())
                .withConfig(configMapAsJsonObject)
                .withLogger(defaultLogger)
                .withHeader(headers)
                .withModuleContext(moduleContext)
                .buildRx();
    }

    @Override
    Single<TLEventProcessor> createProcessor(Class clazz, JsonObject configMapAsJsonObject) {
        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .map(DnpEventHandlerRx.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "The class " + clazz.getSimpleName() + " is not a valid event handler", ex))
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

    /**
     * createMessageProcessor implementation for DnpApplicationVerticleDelegateRx
     * @param clazz                     - Class with message handler annotations
     * @param configMapAsJsonObject     - module config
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
                        TLDBClientsRxCache.getInstance().removeClientsForApp(mdCtx.getAppName()))
                .doOnSuccess(mdCtx ->
                        defaultLogger.info("Application {} successfully removed tldb client from cache ... ",
                                mdCtx.getAppName()))
                .flatMapCompletable(mdCtx -> super.rxUnRegisterConsumers());
    }
}
