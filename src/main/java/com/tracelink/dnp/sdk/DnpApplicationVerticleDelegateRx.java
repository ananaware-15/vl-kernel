package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.rx.DnpApplicationModuleHolderRx;
import com.tracelink.dnp.sdk.utils.TransitionKey;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.STARTUP_DATASPACE;

final class DnpApplicationVerticleDelegateRx extends DnpBaseApplicationVerticleDelegate {

    DnpApplicationVerticleDelegateRx(TLApplicationVerticle parent) {
        super(parent);
        //All singletons, caches specific to this type are initialized here
        // and uninitialized in rxUnRegisterConsumers method
        TLDBDelegatorsCache.getInstance().init(getVertex());
    }

    @Override
    protected ApplicationVerticleType getType() {
        return ApplicationVerticleType.DnpRx;
    }

    @Override
    protected Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return JavaApplicationVerticleDelegateHelper
                .loadSchemasToCacheRepo(moduleContext, scanRecords, parent.getRxVertx(), getType(), defaultLogger)
                .andThen(loadSdkSchemasToCacheRepo(moduleContext));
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
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                .withJsContextPoolSupplier(parent.getContextPoolConductor()::getPoolForHandler)
                .withPrefixLookupManager(parent.getPrefixLookupManager())
                .withPolicyVerifier(parent.getPolicyVerifier())
                .buildRx();
    }

    @Override
    protected Single<TLEventProcessor> createEventProcessor(ScanRecord scanRecord, JsonObject config) {
        return JavaApplicationVerticleDelegateHelper
                .createEventProcessor(scanRecord,
                        defaultLogger,
                        DnpEventHandlerRx.class,
                        handler -> buildEventProcessor(config, handler));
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
                                .withModuleContext(parent.moduleContext)
                                .withLicensePlate(defaultLogger.getLicensePlate())
                                .withJsContextPoolSupplier(parent.getContextPoolConductor()::getPoolForHandler)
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
        return setupEventProcessorBuilder(config, handler)
                .buildGeneric(parent.moduleContext.getPrefix())
                .doOnSuccess(eventProcessors::add)
                .flatMapCompletable(proc -> proc.register(startupContext))
                .doOnComplete(() -> defaultLogger.info("Registered {} generic event handler [{}]",
                        getType(), handler.getInput()))
                .doOnError(ex -> defaultLogger.error("Failed to register " + getType()
                        + " generic event handler [" + handler.getInput() + "]", ex));
    }

    @Override
    protected Single<Map<TransitionKey, Object>> buildConditionMap(ModuleContext moduleContext,
                                                                   List<ScanRecord> scanRecords) {
        return Single.just(scanRecords)
                .flatMap(records -> Observable.fromIterable(records)
                        .flatMapSingle(record -> JavaApplicationVerticleDelegateHelper
                                .createTransitionKey(record, defaultLogger, getConditionKeyFunction()))
                        .toMap(Pair::getLeft, Pair::getRight));
    }

    @Override
    protected Single<Map<TransitionKey, Object>> buildTransitionMap(ModuleContext moduleContext,
                                                                    List<ScanRecord> scanRecords) {
        return Single.just(scanRecords)
                .flatMap(records -> Observable.fromIterable(records)
                        .flatMapSingle(record -> JavaApplicationVerticleDelegateHelper
                                .createTransitionKey(record, defaultLogger, getTransitionKeyFunction()))
                        .toMap(Pair::getLeft, Pair::getRight));
    }

    @Override
    protected Completable postRegistration(ModuleContext moduleContext, TLAppScannerResults scannerResults) {
        return super.postRegistration(moduleContext, scannerResults)
                .andThen(Completable.defer(() -> setupContextPoolMonitoring(moduleContext)));
    }

    private Completable setupContextPoolMonitoring(ModuleContext moduleContext) {
        LogLicensePlate logLicensePlate = new LogLicensePlate("");

        ContextLogger logger = Utils.createLogger(STARTUP_DATASPACE,
                "context-pool-monitor",
                "prometheus",
                ContextPoolConductor.class,
                logLicensePlate.get(),
                moduleContext);

        logger.info("setupContextPoolMonitoring");

        return Try.ofNullable(startupContext)
                .mapTry(DnpContextRx.class::cast)
                .onSuccess(context -> context.timer()
                        .schedulePeriodicTask(60000, ctx -> parent.getContextPoolConductor().logStats(logger)))
                .toMaybe()
                .ignoreElement()
                .onErrorComplete();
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
