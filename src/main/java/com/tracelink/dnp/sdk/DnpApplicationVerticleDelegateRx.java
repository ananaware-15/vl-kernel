package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.handlers.conditions.CommonConditionEventHandler;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.transitions.CommonTransitionEventHandler;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.rx.DnpApplicationModuleHolderRx;
import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;
import com.tracelink.dnp.sdk.utils.TransitionKey;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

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
    protected Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return JavaApplicationVerticleDelegateHelper
                .loadSchemasToCacheRepo(moduleContext, scanRecords, parent.getRxVertx(), getType(), defaultLogger);
    }

    @Override
    protected Single<TLApplicationModuleHolder> createModule(ScanRecord scanRecord) {
        return JavaApplicationVerticleDelegateHelper
                .createModule(scanRecord,
                        defaultLogger,
                        DnpApplicationModuleRx.class,
                        DnpApplicationModuleHolderRx::new);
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
    protected Single<TLEventProcessor> createEventProcessor(ScanRecord scanRecord, JsonObject config) {
        return JavaApplicationVerticleDelegateHelper
                .createEventProcessor(scanRecord,
                        defaultLogger,
                        DnpEventHandlerRx.class,
                        handler -> EventProcessorRegistrationHelperRx.buildEventProcessor(
                                config, handler, getVertex(), parent, defaultLogger));
    }

    @Override
    public Single<TLMessageProcessor> createMessageProcessor(ScanRecord scanRecord, JsonObject config) {
        return JavaApplicationVerticleDelegateHelper
                .createMessageProcessor(scanRecord,
                        defaultLogger,
                        handler -> new DnpMessageProcessorBuilder()
                                .withMessageHandler(handler)
                                .withVertx(getVertex())
                                .withModuleConfig(config)
                                .withThreadPool(TLBaseVerticle.messageHandlersThreadPool)
                                .withModuleContext(parent.moduleContext)
                                .withLicensePlate(defaultLogger.getLicensePlate())
                                .buildRx());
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
    protected Completable postRegistration(ModuleContext moduleContext, TLAppScannerResults scannerResults) {
        JsonObject config = JsonObject.of(moduleContext.getConfigMap());
        return createCommonEventHandlerHelper(scannerResults)
                .flatMapCompletable(helper ->
                        EventProcessorRegistrationHelperRx.registerCommonEventHandlers(moduleContext, config, helper,
                                defaultLogger, getVertex(), parent, startupContext));
    }

    /**
     * Register a one-off event processor.  Used by the app verticle when creating a generic CRUDQB handler.
     *
     * @param handler - Event handler
     * @param config  - Config
     * @return Completable
     */
    Completable createAndRegisterGenericEventProcessor(GenericEventHandlerRx handler, JsonObject config) {
        defaultLogger.debug("Attempting register of generic event handler type [{}] for data object [{}]",
                handler.getEventType(), handler.getDataObject());
        return EventProcessorRegistrationHelperRx
                .setupEventProcessorBuilder(config, handler, getVertex(), parent, defaultLogger)
                .buildGeneric(parent.moduleContext.getPrefix())
                .doOnSuccess(eventProcessors::add)
                .flatMapCompletable(proc -> proc.register(startupContext))
                .doOnComplete(() -> defaultLogger.info("Registered {} generic event handler [{}]",
                        getType(), handler.getInput()))
                .doOnError(ex -> defaultLogger.error("Failed to register " + getType()
                        + " generic event handler [" + handler.getInput() + "]", ex));
    }

    private Single<CommonEventHandlerHelper> createCommonEventHandlerHelper(TLAppScannerResults scannerResults) {
        var conditionMaps =
                buildTransitionMap(scannerResults.getConditionHandlers(), getConditionKeyFunction());
        var transitionMaps =
                buildTransitionMap(scannerResults.getTransitionHandlers(), getTransitionKeyFunction());

        return Single.zip(conditionMaps, transitionMaps,
                (conditions, transitions) -> new CommonEventHandlerHelper()
                        .withConditions(conditions)
                        .withTransitions(transitions));
    }

    /**
     * Build map for workflow transitions.
     *
     * @param scanRecords - Scan records
     * @param keyFunction - Function to create TransitionKey
     * @return Map of TransitionKey and Object
     */
    private Single<Map<TransitionKey, Object>> buildTransitionMap(List<ScanRecord> scanRecords,
                                                                  Function<Class<?>, TransitionKey> keyFunction) {
        return Single.just(scanRecords)
                .flatMap(records -> Observable.fromIterable(records)
                        .flatMapSingle(record -> JavaApplicationVerticleDelegateHelper
                                .createTransitionKey(record, defaultLogger, keyFunction))
                        .toMap(Pair::getLeft, Pair::getRight));
    }

    /**
     * Gets the function necessary to populate the key for a map of condition handlers.
     *
     * @return key function
     */
    private Function<Class<?>, TransitionKey> getConditionKeyFunction() {
        return annotatedClass -> AnnotationProcessor
                .getAnnotation(annotatedClass, TLConditionHandler.class)
                .map(handler -> new TransitionKey(handler.fromState(),
                        handler.toState(), handler.objectType())).get();
    }

    /**
     * Gets the function necessary to populate the key for a map of transition handlers.
     *
     * @return key function
     */
    private Function<Class<?>, TransitionKey> getTransitionKeyFunction() {
        return annotatedClass -> AnnotationProcessor
                .getAnnotation(annotatedClass, TLTransitionEventHandler.class)
                .map(handler -> new TransitionKey(handler.fromState(),
                        handler.toState(), handler.objectType())).get();
    }
}
