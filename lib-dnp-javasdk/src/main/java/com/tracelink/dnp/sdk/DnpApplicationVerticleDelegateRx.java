package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.appregister.ConditionEventScanRecord;
import com.tracelink.dnp.sdk.appregister.JavaClassScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.appregister.TransitionEventScanRecord;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.messages.DnpMessageProcessorBuilderBase;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.rx.DnpApplicationModuleHolderRx;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.TransitionKey;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.STARTUP_DATASPACE;

final class DnpApplicationVerticleDelegateRx extends DnpBaseApplicationVerticleDelegate {

    private final JavaApplicationVerticleDelegateHelper delegateHelper;

    DnpApplicationVerticleDelegateRx(TLApplicationVerticle parent) {
        super(parent);
        //All singletons, caches specific to this type are initialized here
        // and uninitialized in rxUnRegisterConsumers method
        TLDBDelegatorsCache.getInstance().init(getVertex());

        delegateHelper = new JavaApplicationVerticleDelegateHelper(parent.moduleContext.getModuleClassLoader());
    }

    @Override
    protected ApplicationVerticleType getType() {
        return ApplicationVerticleType.DnpRx;
    }

    @Override
    protected Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return delegateHelper.loadSchemasToCacheRepo(moduleContext, scanRecords, parent.getRxVertx(),
                getType(), defaultLogger);
    }

    @Override
    protected Single<TLApplicationModuleHolder> createModule(ScanRecord scanRecord) {
        return delegateHelper.createModule(scanRecord, DnpApplicationModuleRx.class, DnpApplicationModuleHolderRx::new);
    }

    @Override
    protected Maybe<TLContext> createStartupContext(ModuleContext moduleContext,
                                                    JsonObject configMapAsJsonObject,
                                                    ContextLogger logger) {
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(getVertex())
                .withConfig(configMapAsJsonObject)
                .withLogger(logger)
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
        return delegateHelper.createEventProcessor(scanRecord, DnpEventHandlerRx.class,
                handler -> buildEventProcessor(scanRecord, config, handler));
    }

    @Override
    public Single<TLMessageProcessor> createMessageProcessor(ScanRecord scanRecord, JsonObject config) {
        return delegateHelper
                .createMessageProcessor(scanRecord,
                        handler -> DnpMessageProcessorBuilderBase.createMessageProcessorBuilder(handler)
                                .withVertx(getVertex())
                                .withModuleConfig(config)
                                .withModuleContext(parent.moduleContext)
                                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                                .withLicensePlate(defaultLogger.getLicensePlate())
                                .withJsContextPoolSupplier(parent.getContextPoolConductor()::getPoolForHandler)
                                .withScanRecord(scanRecord)
                                .withApplicationCoordinator(parent.getApplicationCoordinator())
                                .withPipelineManager(parent.getPipelineManagerRegistry()
                                        .getTlMessagePipelineManager(parent.moduleContext.getAppName()))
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
                .flatMapCompletable(proc -> proc.localRegister(startupContext))
                .doOnComplete(() -> defaultLogger.info("Registered {} generic event handler [{}]",
                        getType(), handler.getInput()))
                .doOnError(ex -> defaultLogger.error("Failed to register " + getType()
                        + " generic event handler [" + handler.getInput() + "]", ex));
    }

    @Override
    protected Single<Map<TransitionKey, Object>> buildConditionMap(ModuleContext moduleContext,
                                                                   List<ScanRecord> scanRecords) {
        return Observable.fromIterable(scanRecords)
                .flatMapSingle(record -> buildConditionKey(record)
                        .map(key -> Pair.of(key, delegateHelper.createTransitionObject(record, defaultLogger)))
                        .toSingle())
                .filter(pair -> ObjectUtils.allNotNull(pair.getLeft(), pair.getRight()))
                .toMap(Pair::getLeft, Pair::getRight);
    }

    private Try<TransitionKey> buildConditionKey(ScanRecord scanRecord) {
        return Try.ofNullable(scanRecord)
                .mapTry(ConditionEventScanRecord.class::cast)
                .map(ConditionEventScanRecord::getHandlerInfo)
                .map(TransitionKey::fromHandlerInfo)
                .recoverWith(ex -> Try.ofNullable(scanRecord)
                        .mapTry(JavaClassScanRecord.class::cast)
                        .map(JavaClassScanRecord::getAnnotatedClass)
                        .map(clazz -> clazz.getAnnotation(TLConditionHandler.class))
                        .filter(Objects::nonNull)
                        .mapException(ex1 -> {
                            if (ex1 instanceof NoSuchElementException) {
                                return new IllegalArgumentException("Invalid condition ScanRecord type: "
                                        + scanRecord.getClass().getName());
                            }
                            return ex1;
                        })
                        .map(TransitionKey::fromAnnotation));
    }

    @Override
    protected Single<Map<TransitionKey, Object>> buildTransitionMap(ModuleContext moduleContext,
                                                                    List<ScanRecord> scanRecords) {
        return Observable.fromIterable(scanRecords)
                .flatMapSingle(record -> buildTransitionKey(record)
                        .map(key -> Pair.of(key, delegateHelper.createTransitionObject(record, defaultLogger)))
                        .toSingle())
                .filter(pair -> ObjectUtils.allNotNull(pair.getLeft(), pair.getRight()))
                .toMap(Pair::getLeft, Pair::getRight);
    }

    private Try<TransitionKey> buildTransitionKey(ScanRecord scanRecord) {
        return Try.ofNullable(scanRecord)
                .mapTry(TransitionEventScanRecord.class::cast)
                .map(TransitionEventScanRecord::getHandlerInfo)
                .map(TransitionKey::fromHandlerInfo)
                .recoverWith(ex -> Try.ofNullable(scanRecord)
                        .mapTry(JavaClassScanRecord.class::cast)
                        .map(JavaClassScanRecord::getAnnotatedClass)
                        .map(clazz -> clazz.getAnnotation(TLTransitionEventHandler.class))
                        .filter(Objects::nonNull)
                        .mapException(ex1 -> {
                            if (ex1 instanceof NoSuchElementException) {
                                return new IllegalArgumentException("Invalid transition ScanRecord type: "
                                        + scanRecord.getClass().getName());
                            }
                            return ex1;
                        })
                        .map(TransitionKey::fromAnnotation));
    }

    @Override
    protected Completable postRegistration(ModuleContext moduleContext, TLAppScannerResults scannerResults) {
        return super.postRegistration(moduleContext, scannerResults)
                .andThen(Completable.defer(() -> setupContextPoolMonitoring(moduleContext)));
    }

    private Completable setupContextPoolMonitoring(ModuleContext moduleContext) {
        ContextLogger logger = Utils.createLogger(STARTUP_DATASPACE,
                "context-pool-monitor",
                GlobalConstants.LOGGER_OWNER_ID,
                ContextPoolConductor.class,
                GlobalConstants.INITIAL_LP,
                moduleContext);

        logger.info("Initializing ContextPool monitoring");

        return Try.ofNullable(startupContext)
                .mapTry(DnpContextRx.class::cast)
                .onSuccess(context -> context.timer()
                        .schedulePeriodicTask(60000, ctx -> parent.getContextPoolConductor().logStats(logger)))
                .toMaybe()
                .ignoreElement()
                .onErrorComplete();
    }
}
