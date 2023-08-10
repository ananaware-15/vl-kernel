package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.module.DnpApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.utils.TransitionKey;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

final class DnpApplicationVerticleDelegate extends DnpBaseApplicationVerticleDelegate {

    private final JavaApplicationVerticleDelegateHelper delegateHelper;

    DnpApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
        //All singletons, caches specific to this type are initialized here
        // and uninitialized in rxUnRegisterConsumers method
        TLDBDelegatorsCache.getInstance().init(getVertex());

        delegateHelper = new JavaApplicationVerticleDelegateHelper(parent.moduleContext.getModuleClassLoader());
    }

    @Override
    protected ApplicationVerticleType getType() {
        return ApplicationVerticleType.Dnp;
    }

    @Override
    protected Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return delegateHelper.loadSchemasToCacheRepo(moduleContext, scanRecords, parent.getRxVertx(),
                getType(), defaultLogger);
    }

    @Override
    protected Single<TLApplicationModuleHolder> createModule(ScanRecord scanRecord) {
        return delegateHelper.createModule(scanRecord, DnpApplicationModule.class, DnpApplicationModuleHolder::new);
    }

    @Override
    protected Maybe<TLContext> createStartupContext(ModuleContext moduleContext,
                                                    JsonObject configMapAsJsonObject,
                                                    ContextLogger logger) {
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX)
                .withVertx(getVertex())
                .withConfig(configMapAsJsonObject)
                .withLogger(logger)
                .withHeader(createStartupHeaders(moduleContext, configMapAsJsonObject))
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(parent.getVaultKeyLoader())
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                .withPrefixLookupManager(parent.getPrefixLookupManager())
                .withPolicyVerifier(parent.getPolicyVerifier())
                .buildNonRx();
    }

    @Override
    protected Single<TLEventProcessor> createEventProcessor(ScanRecord scanRecord, JsonObject config) {
        return delegateHelper.createEventProcessor(scanRecord, DnpEventHandler.class,
                handler -> new DnpEventProcessorBuilder()
                        .withEventHandler(handler)
                        .withVertx(getVertex())
                        .withModuleConfig(config)
                        .withModuleContext(parent.moduleContext)
                        .withLicensePlate(defaultLogger.getLicensePlate())
                        .withVaultKeyLoader(parent.vaultKeyLoader)
                        .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                        .withPrefixLookupManagerVertex(parent.getPrefixLookupManager())
                        .withPolicyVerifier(parent.getPolicyVerifier())
                        .withScanRecord(scanRecord)
                        .buildNonRx(parent.moduleContext.getPrefix()));
    }

    @Override
    protected Single<TLMessageProcessor> createMessageProcessor(ScanRecord scanRecord, JsonObject config) {
        return delegateHelper.createMessageProcessor(scanRecord,
                handler -> new DnpMessageProcessorV1Builder()
                        .withMessageHandler(handler)
                        .withVertx(getVertex())
                        .withModuleConfig(config)
                        .withModuleContext(parent.moduleContext)
                        .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                        .withLicensePlate(defaultLogger.getLicensePlate())
                        .withScanRecord(scanRecord)
                        .withApplicationCoordinator(parent.getApplicationCoordinator())
                        .withPipelineManager(parent.getPipelineManagerRegistry()
                                .getTlMessagePipelineManager(parent.moduleContext.getAppName()))
                        .buildNonRx());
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
                .flatMapCompletable(mdCtx -> super.rxUnRegisterConsumers());
    }

    @Override
    protected Single<Map<TransitionKey, Object>> buildConditionMap(ModuleContext moduleContext,
                                                                   List<ScanRecord> conditionHandlers) {
        return Single.just(new HashMap<>());
    }

    @Override
    protected Single<Map<TransitionKey, Object>> buildTransitionMap(ModuleContext moduleContext,
                                                                    List<ScanRecord> transitionHandlers) {
        return Single.just(new HashMap<>());
    }
}
