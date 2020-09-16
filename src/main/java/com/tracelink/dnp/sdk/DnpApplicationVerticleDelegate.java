package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.MemCachedClientDelegateCache;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.module.DnpApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

final class DnpApplicationVerticleDelegate extends DnpBaseApplicationVerticleDelegate {

    DnpApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
        //All singletons, caches specific to this type are initialized here
        // and uninitialized in rxUnRegisterConsumers method
        TLDBDelegatorsCache.getInstance().init(getVertex());
    }

    @Override
    protected Type getType() {
        return Type.Dnp;
    }

    @Override
    protected Maybe<TLContext> createStartupContext(ModuleContext moduleContext, JsonObject configMapAsJsonObject) {
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX)
                .withVertx(getVertex())
                .withConfig(configMapAsJsonObject)
                .withLogger(defaultLogger)
                .withHeader(createStartupHeaders(moduleContext, configMapAsJsonObject))
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(parent.getVaultKeyLoader())
                .withOpaClient(parent.getOpaClient())
                .withPolicyLoader(parent.getPolicyLoader())
                .buildNonRx();
    }

    @Override
    Single<TLEventProcessor> createProcessor(Class clazz, JsonObject configMapAsJsonObject) {
        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .map(DnpEventHandler.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "The class " + clazz.getSimpleName() + " is not a valid event handler", ex))
                .flatMap(handler ->
                        new DnpEventProcessorBuilder()
                                .withEventHandler(handler)
                                .withVertx(getVertex())
                                .withOpaClient(parent.getOpaClient())
                                .withModuleConfig(configMapAsJsonObject)
                                .withModuleContext(parent.moduleContext)
                                .withThreadPool(TLBaseVerticle.threadPool)
                                .withLicensePlate(defaultLogger.getLicensePlate())
                                .withVaultKeyLoader(parent.vaultKeyLoader)
                                .withPolicyLoader(parent.getPolicyLoader())
                                .buildNonRx(parent.moduleContext.getPrefix()));
    }

    /**
     * createMessageProcessor implementation for DnpApplicationVerticleDelegate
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
                            .withModuleContext(parent.moduleContext)
                            .withThreadPool(parent.messageHandlersThreadPool)
                            .withLicensePlate(defaultLogger.getLicensePlate())
                            .buildNonRx());
    }



    @Override
    protected Single<TLApplicationModuleHolder> createModule(Class clazz) {
        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .map(DnpApplicationModule.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "The class " + clazz.getSimpleName() + " is not a valid application module", ex))
                .map(DnpApplicationModuleHolder::new);
    }

    @Override
    Completable rxUnRegisterConsumers() {
        //All singletons, caches specific to this type are uninitialized here in this method
        return getModuleContext()
                //removing tldb client from cache
                .doOnSuccess(mdCtx ->
                        TLDBDelegatorsCache.getInstance().removeClientsForApp(mdCtx.getAppName()))
                .doOnSuccess(mdCtx ->
                        defaultLogger.info("Application {} successfully removed tldb client from cache ... ",
                                mdCtx.getAppName()))
                //removing memcached client from cache
                .doOnSuccess(mdCtx ->
                        MemCachedClientDelegateCache.getInstance().removeClientsForApp(mdCtx.getAppName()))
                .doOnSuccess(mdCtx ->
                        defaultLogger.info("Application {} successfully removed memcached client from cache ... ",
                                mdCtx.getAppName()))
                .flatMapCompletable(mdCtx -> super.rxUnRegisterConsumers());
    }
}
