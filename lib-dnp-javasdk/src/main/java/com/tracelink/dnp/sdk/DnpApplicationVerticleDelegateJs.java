package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.appregister.ConditionEventScanRecord;
import com.tracelink.dnp.sdk.appregister.EventScanRecord;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.appregister.ModuleScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TransitionEventScanRecord;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.sdk.graal.DebugControllerImpl;
import com.tracelink.dnp.sdk.graal.FileMonitor;
import com.tracelink.dnp.sdk.graal.HotReloadControllerImpl;
import com.tracelink.dnp.sdk.graal.HotReloadRegistry;
import com.tracelink.dnp.sdk.graal.JsConfigOptions;
import com.tracelink.dnp.sdk.graal.JsEntitySet;
import com.tracelink.dnp.sdk.handlers.conditions.JsConditionHandlerEntity;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.DnpMessageProcessorBuilderBase;
import com.tracelink.dnp.sdk.handlers.messages.DnpMessageProcessorJsBase;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.transitions.JsTransitionActionHandlerEntity;
import com.tracelink.dnp.sdk.models.moduledef.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.models.moduledef.TransitionEventHandlerInfo;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.js.DnpApplicationModuleHolderJs;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.utils.TransitionKey;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.Optional;

class DnpApplicationVerticleDelegateJs extends DnpBaseApplicationVerticleDelegate {

    private final JsEntitySet jsEntities = new JsEntitySet();
    private ApplicationCoordinator applicationCoordinator = null;
    private HotReloadControllerImpl hotReloadController = null;
    private FileMonitor fileMonitor = null;
    private DebugControllerImpl debugController = null;

    DnpApplicationVerticleDelegateJs(TLApplicationVerticle parent) {
        super(parent);
    }

    @Override
    protected Completable onInitialize() {
        return super.onInitialize()
                .andThen(Single.defer(this::createStartupContext)
                        .flatMapCompletable(contextJs -> initCoordinator(contextJs)
                                .andThen(Completable.defer(() -> initHotReload(contextJs)))
                                .andThen(Completable.defer(() -> initDebugging(contextJs)))))
                .andThen(Completable.fromAction(() -> processConfigChange(parent.moduleContext.getConfigMap())));
    }

    private Completable initCoordinator(DnpContextJs contextJs) {
        return ApplicationCoordinator.builder()
                .withLanguage(JsLanguageProvider.getLanguage(contextJs))
                .withVertx(parent.getRxVertx())
                .withModuleContext(parent.moduleContext)
                .withFileSystem(parent.getFileSystem())
                .withLogger(defaultLogger)
                .build()
                .onSuccess(coordinator -> this.applicationCoordinator = coordinator)
                .onFailure(ex -> defaultLogger.error("Failed to create ApplicationCoordinator", ex))
                .toCompletable();
    }

    private Completable initHotReload(DnpContextJs contextJs) {
        ModuleContext moduleContext = parent.moduleContext;
        ContextLogger logger = defaultLogger;

        return HotReloadControllerImpl.builder()
                .withContext(contextJs)
                .withJsEntities(jsEntities)
                .withMessenger(parent.getMessenger())
                .withRootDirectory(moduleContext.getDeployedAt())
                .withPoolSupplier(parent.getContextPoolConductor()::getPoolForHandler)
                .build()
                .onSuccess(hrc -> this.hotReloadController = hrc)
                .onSuccess(hrc -> HotReloadRegistry.registerController(moduleContext, hrc, defaultLogger))
                .onFailure(ex -> logger.error("Failed to create HotReloadController", ex))
                .flatMap(hrc -> FileMonitor.builder()
                        .withVertx(parent.getVertx())
                        .withRootDirectory(moduleContext.getDeployedAt())
                        .withLogger(logger)
                        .withMessenger(parent.getMessenger())
                        .build()
                        .onSuccess(fm -> fileMonitor = fm)
                        .onSuccess(fm -> logger.info("Created FileMonitor for " + fm.getRootDirectory()))
                        .onFailure(ex -> logger.error("Failed to create FileMonitor for "
                                + moduleContext.getDeployedAt(), ex)))
                .toCompletable();
    }

    private Completable initDebugging(DnpContextJs contextJs) {
        return DebugControllerImpl.builder()
                .withContext(contextJs)
                .withConfig(JsonObject.of(parent.moduleContext.getConfigMap()))
                .withJsEntities(jsEntities)
                .withMessenger(parent.getMessenger())
                .withPoolSupplier(parent.getContextPoolConductor()::getPoolForHandler)
                .build()
                .onSuccess(dbg -> debugController = dbg)
                .onFailure(ex -> defaultLogger.error("Failed to create DebugController", ex))
                .toCompletable();
    }

    @Override
    protected Completable onConfigChange(Map<String, Object> configMap) {
        return super.onConfigChange(configMap)
                .andThen(Completable.fromAction(() -> processConfigChange(configMap)));
    }

    private void processConfigChange(Map<String, Object> configMap) {
        JsConfigOptions jsConfigOptions = new JsConfigOptions(configMap);
        Optional.ofNullable(hotReloadController).ifPresent(hrc -> hrc.enable(jsConfigOptions.isEnableHotReload()));
        Optional.ofNullable(fileMonitor).ifPresent(fm -> fm.enable(jsConfigOptions.isEnableHotReload()));
    }

    @Override
    protected ApplicationVerticleType getType() {
        return ApplicationVerticleType.DnpJs;
    }

    @Override
    protected Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return SchemasRepo.getInstance(parent.getRxVertx(), defaultLogger)
                .loadJsSchemasToCacheRepo(moduleContext)
                .doOnError(error -> defaultLogger.error("Failed to load " + getType() + " schemas", error))
                .doOnSuccess(schemasForApp ->
                        defaultLogger.info("{} schemas loaded for app:{} from {} module:{}",
                                schemasForApp.size(), moduleContext.getAppName(),
                                getType(), moduleContext.getModuleName()))
                .ignoreElement();
    }

    @Override
    protected Single<TLApplicationModuleHolder> createModule(ScanRecord scanRecord) {
        return Single.just(scanRecord)
                .map(ModuleScanRecord.class::cast)
                .doOnSuccess(record -> {
                    if (StringUtils.isEmpty(record.getModuleAnnotation().getModuleFileName())) {
                        record.getModuleAnnotation().setModuleFileName("module.js");
                    }
                })
                .map(record -> new DnpApplicationModuleHolderJs(parent.moduleContext, record,
                        parent.getContextPoolConductor()::getPoolForHandler))
                .doOnSuccess(holder -> jsEntities.add(holder.getEntity()))
                .map(TLApplicationModuleHolder.class::cast);
    }

    private Single<DnpContextJs> createStartupContext() {
        ModuleContext moduleContext = parent.moduleContext;
        return createStartupContext(moduleContext, JsonObject.of(moduleContext.getConfigMap()))
                .map(DnpContextJs.class::cast)
                .toSingle();
    }

    @Override
    protected Maybe<TLContext> createStartupContext(ModuleContext moduleContext, JsonObject configMapAsJsonObject) {
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.JS)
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
                .buildJs();
    }

    @Override
    protected Single<TLEventProcessor> createEventProcessor(ScanRecord scanRecord, JsonObject config) {
        return Single.just(scanRecord)
                .map(EventScanRecord.class::cast)
                .map(EventScanRecord::getHandlerInfo)
                .flatMap(handlerInfo -> new DnpEventProcessorBuilder()
                        .withJsHandlerInfo(handlerInfo)
                        .withJsContextPoolSupplier(parent.getContextPoolConductor()::getPoolForHandler)
                        .withVertx(getVertex())
                        .withModuleConfig(config)
                        .withModuleContext(parent.moduleContext)
                        .withVaultKeyLoader(parent.getVaultKeyLoader())
                        .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                        .withLicensePlate(defaultLogger.getLicensePlate())
                        .withPrefixLookupManagerVertex(parent.getPrefixLookupManager())
                        .withPolicyVerifier(parent.getPolicyVerifier())
                        .withScanRecord(scanRecord)
                        .buildJs(parent.moduleContext.getPrefix()))
                .doOnSuccess(proc -> jsEntities.add(proc.getEntity()))
                .map(TLEventProcessor.class::cast);
    }

    @Override
    protected Single<TLMessageProcessor> createMessageProcessor(ScanRecord scanRecord, JsonObject config) {
        return Single.just(scanRecord)
                .map(MessageScanRecord.class::cast)
                .map(MessageScanRecord::getHandlerInfo)
                .flatMap(messageHandlerInfo -> DnpMessageProcessorBuilderBase
                        .createJsMessageProcessorBuilder(messageHandlerInfo)
                        .withJsContextPoolSupplier(parent.getContextPoolConductor()::getPoolForHandler)
                        .withVertx(getVertex())
                        .withModuleConfig(config)
                        .withModuleContext(parent.moduleContext)
                        .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                        .withLicensePlate(defaultLogger.getLicensePlate())
                        .withScanRecord(scanRecord)
                        .withPipelineManager(parent.getPipelineManagerRegistry()
                                .getTlMessagePipelineManager(parent.moduleContext.getAppName()))
                        .buildJs())
                .doOnSuccess(proc -> jsEntities.add(((DnpMessageProcessorJsBase) proc).getEntity()));
    }

    @Override
    protected Completable registerCommonEventProcessor(TLEventProcessor processor) {
        return processor.register(((DnpContextJs) startupContext).contextRx())
                .doOnError(ex -> defaultLogger.error("Failed to register " + getType() + " event processor", ex))
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }

    @Override
    protected Single<Map<TransitionKey, Object>> buildConditionMap(ModuleContext moduleContext,
                                                                   List<ScanRecord> conditionHandlers) {
        return Observable.fromIterable(conditionHandlers)
                .map(ConditionEventScanRecord.class::cast)
                .map(ConditionEventScanRecord::getHandlerInfo)
                .flatMapSingle(info -> registerJsConditionHandler(moduleContext, info))
                .toMap(Pair::getLeft, Pair::getRight);
    }

    @Override
    Completable onStop() {
        return super.onStop()
                .andThen(Completable.fromAction(() ->
                        Optional.ofNullable(hotReloadController).ifPresent(HotReloadControllerImpl::shutdown)))
                .andThen(Completable.fromAction(() ->
                        Optional.ofNullable(debugController).ifPresent(DebugControllerImpl::shutdown)))
                .andThen(Completable.fromAction(() ->
                        HotReloadRegistry.unregisterController(parent.moduleContext, defaultLogger)));
    }

    /**
     * Takes a single js condition info and adds it to the repo map.
     *
     * @param moduleContext Module information
     * @param conditionInfo condition
     * @return Completable of operation
     */
    private Single<Pair<TransitionKey, Object>> registerJsConditionHandler(ModuleContext moduleContext,
                                                                           ConditionEventHandlerInfo conditionInfo) {
        String location = StringUtils
                .joinWith("/", moduleContext.getDeployedAt(), conditionInfo.getHandler());
        return Single.just(conditionInfo)
                .map(condition -> new JsConditionHandlerEntity(location, conditionInfo,
                        parent.getContextPoolConductor()::getPoolForHandler))
                .doOnSuccess(jsEntities::add)
                .map(handler -> Pair.of(TransitionKey.fromHandlerInfo(conditionInfo), handler));
    }

    @Override
    protected Single<Map<TransitionKey, Object>> buildTransitionMap(ModuleContext moduleContext,
                                                                    List<ScanRecord> transitionRecords) {
        return Observable.fromIterable(transitionRecords)
                .map(TransitionEventScanRecord.class::cast)
                .map(TransitionEventScanRecord::getHandlerInfo)
                .flatMapSingle(info -> registerJsTransitionHandler(moduleContext, info))
                .toMap(Pair::getLeft, Pair::getRight);
    }

    /**
     * Takes a single js transition info and adds it to the repo map.
     *
     * @param moduleContext  Module information
     * @param transitionInfo transition aspects
     * @return Completable of operation
     */
    private Single<Pair<TransitionKey, Object>> registerJsTransitionHandler(ModuleContext moduleContext,
                                                                            TransitionEventHandlerInfo transitionInfo) {
        String location = StringUtils
                .joinWith("/", moduleContext.getDeployedAt(), transitionInfo.getHandler());
        return Single.just(transitionInfo)
                .map(condition -> new JsTransitionActionHandlerEntity(location, transitionInfo,
                        parent.getContextPoolConductor()::getPoolForHandler))
                .doOnSuccess(jsEntities::add)
                .map(handler -> Pair.of(TransitionKey.fromHandlerInfo(transitionInfo), handler));
    }
}
