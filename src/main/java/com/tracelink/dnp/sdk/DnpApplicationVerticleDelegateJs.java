package com.tracelink.dnp.sdk;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.appregister.JsConditionEventScanRecord;
import com.tracelink.dnp.sdk.appregister.JsEventScanRecord;
import com.tracelink.dnp.sdk.appregister.JsMessageScanRecord;
import com.tracelink.dnp.sdk.appregister.JsModuleScanRecord;
import com.tracelink.dnp.sdk.appregister.JsTransitionEventScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.graal.FileMonitor;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.handlers.conditions.JsConditionHandler;
import com.tracelink.dnp.sdk.handlers.transitions.JsTransitionActionHandler;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.models.js.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.models.js.TransitionEventHandlerInfo;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.js.DnpApplicationModuleHolderJs;
import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;
import com.tracelink.dnp.sdk.utils.TransitionKey;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.JsUtils.JS_DIRECTORY;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class DnpApplicationVerticleDelegateJs extends DnpBaseApplicationVerticleDelegate {

    private GraalContextPoolBuilder.PoolType poolType;
    private boolean logPoolCreate = true;
    private Map<String, Object> configMapWithoutDebugOptions;

    DnpApplicationVerticleDelegateJs(TLApplicationVerticle parent) {
        super(parent);

        FileMonitor.getInstance().initialize(parent.getVertx(), JS_DIRECTORY, defaultLogger);
        processConfigChange(parent.moduleContext.getConfigMap());
    }

    @Override
    protected void onConfigChange(Map<String, Object> configMap) {
        // Local config update needs to be done first
        processConfigChange(configMap);
        // Base config update will also call onConfigChange for all delegates
        super.onConfigChange(configMap);
    }

    private void processConfigChange(Map<String, Object> configMap) {
        boolean hotReload = MapUtils.getBoolean(configMap, "enableHotReload", true);
        if (hotReload) {
            poolType = GraalContextPoolBuilder.PoolType.BOTTOMLESS;
        } else {
            poolType = GraalContextPoolBuilder.PoolType.STANDARD;
        }

        FileMonitor.getInstance().enable(hotReload);
        defaultLogger.info("JS application verticle configured : hotReload=[{}]", hotReload);

        var poolOverrides = configMap.entrySet().stream()
                .filter(es -> es.getKey().startsWith("jsContext"))
                .map(es -> String.format("%s=[%s]", es.getKey(), es.getValue()))
                .collect(Collectors.toList());

        if (!poolOverrides.isEmpty()) {
            defaultLogger.info("Using JS context pool config overrides: " + String.join(", ", poolOverrides));
        }

        this.configMapWithoutDebugOptions = createConfigMapWithoutDebugOptions(configMap);
        logPoolCreate = true;
    }

    @Override
    protected Type getType() {
        return Type.DnpJs;
    }

    @Override
    protected Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<ScanRecord> scanRecords) {
        return Completable.defer(() ->
                SchemasRepo.getInstance(parent.getRxVertx(), defaultLogger).loadJsSchemasToCacheRepo(moduleContext))
                .doOnError(error -> defaultLogger.error("Failed to load " + getType() + " schemas", error))
                .doOnComplete(() -> defaultLogger.info("Successfully loaded {} schemas", getType()));
    }

    @Override
    protected Single<TLApplicationModuleHolder> createModule(ScanRecord scanRecord) {
        return Single.just(scanRecord)
                .map(JsModuleScanRecord.class::cast)
                .map(record -> new DnpApplicationModuleHolderJs(parent.moduleContext,
                        createGraalContextPool(parent.moduleContext.getModuleName()),
                        record));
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
                .withOpaClient(parent.getOpaClient())
                .withPolicyLoader(parent.getPolicyLoader())
                .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                .buildJs();
    }

    @Override
    protected Single<TLEventProcessor> createEventProcessor(ScanRecord scanRecord, JsonObject config) {
        return Single.just(scanRecord)
                .map(JsEventScanRecord.class::cast)
                .map(JsEventScanRecord::getEventHandlerInfo)
                .flatMap(handlerInfo -> new DnpEventProcessorBuilder()
                        .withJsHandlerInfo(handlerInfo)
                        .withJsContextPoolSupplier(this::createGraalContextPool)
                        .withVertx(getVertex())
                        .withOpaClient(parent.getOpaClient())
                        .withModuleConfig(config)
                        .withModuleContext(parent.moduleContext)
                        .withThreadPool(TLBaseVerticle.threadPool)
                        .withVaultKeyLoader(parent.getVaultKeyLoader())
                        .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                        .withLicensePlate(defaultLogger.getLicensePlate())
                        .withPolicyLoader(parent.getPolicyLoader())
                        .buildJs(parent.moduleContext.getPrefix()));
    }

    @Override
    protected Single<TLMessageProcessor> createMessageProcessor(ScanRecord scanRecord, JsonObject config) {
        return Single.just(scanRecord)
                .map(JsMessageScanRecord.class::cast)
                .map(JsMessageScanRecord::getMessageHandlerInfo)
                .flatMap(messageHandlerInfo -> new DnpMessageProcessorBuilder()
                        .withJsHandlerInfo(messageHandlerInfo)
                        .withJsContextPoolSupplier(this::createGraalContextPool)
                        .withVertx(getVertex())
                        .withModuleConfig(config)
                        .withThreadPool(TLBaseVerticle.messageHandlersThreadPool)
                        .withModuleContext(parent.moduleContext)
                        .withLicensePlate(defaultLogger.getLicensePlate())
                        .buildJs());
    }

    @Override
    protected Completable postRegistration(ModuleContext moduleContext, TLAppScannerResults scannerResults) {
        CommonEventHandlerHelper commonHelper = new CommonEventHandlerHelper();
        return buildJsConditionHandlers(moduleContext, scannerResults.getConditionHandlers(), commonHelper)
                .doOnError(error -> defaultLogger.error(
                        "Encountered issue while building condition JS handlers: ", error))
                .andThen(Completable.defer(() ->
                        buildJsTransitionActionHandlers(moduleContext, scannerResults.getTransitionHandlers(),
                                commonHelper)))
                .doOnError(error -> defaultLogger.error(
                        "Encountered issue while building transition JS handlers: ", error))
                .andThen(Completable.defer(() -> registerCommonEventHandlers(moduleContext,
                        JsonObject.of(moduleContext.getConfigMap()), commonHelper)))
                .doOnError(error -> defaultLogger.error(
                        "Encountered issue while registering java common event handlers: ", error));
    }

    private GraalContextPool createGraalContextPool(String name) {
        //if the debuggingSource option is present then enable the debugger
        var jsOptions = MapUtils.getMap(parent.moduleContext.getConfigMap(), "jsContextOptions");
        boolean enableDebugging = Objects.nonNull(jsOptions)
                && jsOptions.containsKey("debuggingSource")
                && name.equals(jsOptions.get("debuggingSource"));

        GraalContextPoolBuilder.PoolType poolTypeToUse = poolType;
        Map<String, Object> configMapToUse = this.configMapWithoutDebugOptions;
        Map<String, String> inspectOptions = null;
        if (enableDebugging) {
            poolTypeToUse = GraalContextPoolBuilder.PoolType.BOTTOMLESS;
            configMapToUse = createConfigMapWithDebugOptions(parent.moduleContext.getConfigMap());
            Map<String, String> jsContextOptionsToUse = GraalContextPool.getJsContextOptions(configMapToUse);

            String keyword = "inspect";
            String prefix = keyword + ".";
            inspectOptions = Maps.filterKeys(Maps.newHashMap(jsContextOptionsToUse),
                    key -> Objects.nonNull(key) && (key.equals(keyword) || key.startsWith(prefix)));
            inspectOptions.keySet().forEach(jsContextOptionsToUse::remove);
            configMapToUse.put("jsContextOptions", jsContextOptionsToUse);
        }

        var pool = GraalContextPool.builder()
                .withEngine(new GraalEngine(getVertex(), defaultLogger, inspectOptions))
                .withModuleContext(parent.moduleContext)
                .withConfig(configMapToUse)
                .withName(name)
                .withLogger(defaultLogger)
                .build(poolTypeToUse);

        if (logPoolCreate && !enableDebugging) {
            defaultLogger.info("Created context pool with config: {}", Json.encode(pool.getConfig()));
            logPoolCreate = false;
        }

        return pool;
    }

    private Map<String, Object> createConfigMapWithoutDebugOptions(Map<String, Object> configMap) {
        Map<String, Object> filteredConfigMap = Maps.newHashMap(configMap);
        if (filteredConfigMap.containsKey("jsContextOptions")) {
            Map<String, String> contextOptions = GraalContextPool.getJsContextOptions(filteredConfigMap);
            Map<String, String> filteredContextOptions = Maps.filterEntries(
                    contextOptions, entry -> Objects.nonNull(entry)
                            && !StringUtils.contains(entry.getKey(), "debuggingSource")
                            && !StringUtils.startsWith(entry.getKey(), "inspect.")
                            && !StringUtils.contains(entry.getKey(), "inspect"));
            filteredConfigMap.put("jsContextOptions", filteredContextOptions);
        }
        return filteredConfigMap;
    }

    private Map<String, Object> createConfigMapWithDebugOptions(Map<String, Object> configMap) {
        var configMapWithDebugOptions = Maps.newHashMap(configMap);
        Map<String, String> contextOptions = GraalContextPool.getJsContextOptions(configMapWithDebugOptions);
        //Removing the debuggingSource since it is not an engine option.
        String debuggingSource = contextOptions.remove("debuggingSource");
        //if the user sets the debuggingSource but forgets to set the inspect option then
        //this logic will auto add the default inspect option.
        contextOptions.putIfAbsent("inspect", "");

        String inspectValue = contextOptions.get("inspect");
        String hostAndPort = "localhost:9229";//this is the default value
        if (StringUtils.isNotEmpty(inspectValue)) {
            String host = "localhost";
            String port;
            if (inspectValue.contains(":")) {
                host = StringUtils.defaultIfEmpty(StringUtils.substringBefore(inspectValue, ":"),
                        "localhost").trim();
                port = StringUtils.defaultIfEmpty(StringUtils.substringAfter(inspectValue, ":"),
                        "9229").trim();
            } else {
                //if only the port is specified
                //jsOptions.getInteger("inspect")
                port = Try.of(() -> Integer.valueOf(inspectValue))
                        .onFailure(error ->
                                defaultLogger.error("Bad configuration value for inspect option {}. "
                                                + "The correct format for it is [host:port] or just [port]",
                                        inspectValue))
                        .orElse(9229).toString();
            }
            hostAndPort = host + ":" + port;
        }
        String path = contextOptions.getOrDefault("inspect.Path", uuid());
        String url = String.format("devtools://devtools/bundled/js_app.html?ws=%s/%s", hostAndPort, path);
        defaultLogger.info("Started JS debugging session on {} for source {}. "
                        + "Please open the following URL in Chrome {}",
                hostAndPort,
                debuggingSource,
                url);
        contextOptions.put("inspect", hostAndPort);

        configMapWithDebugOptions.put("jsContextOptions", contextOptions);
        return configMapWithDebugOptions;
    }

    /**
     * Reads the JsYml data and builds condition handlers.
     *
     * @param moduleContext     Module information
     * @param conditionHandlers list of from state, to state, object types
     * @param commonHelper      Contains maps to populate to register common helpers
     * @return Completable of operation
     */
    private Completable buildJsConditionHandlers(ModuleContext moduleContext, List<ScanRecord> conditionHandlers,
                                                 CommonEventHandlerHelper commonHelper) {
        return Single.just(conditionHandlers).flatMapCompletable(
                conditions -> Observable.fromIterable(conditions).map(JsConditionEventScanRecord.class::cast)
                        .flatMapCompletable(conditionInfo -> registerJsConditionHandler(moduleContext,
                                conditionInfo.getConditionEventHandlerInfo(), commonHelper)
                                // ignore the error if handlers fail to register
                                .onErrorComplete())).doOnComplete(() -> defaultLogger
                .info("Total {} Condition Handlers registered: {}", getType(), commonHelper.getConditions().size()));
    }

    /**
     * Takes a single js condition info and adds it to the repo map.
     *
     * @param moduleContext Module information
     * @param conditionInfo condition aspects
     * @param commonHelper      Contains maps to populate to register common helpers
     * @return Completable of operation
     */
    private Completable registerJsConditionHandler(ModuleContext moduleContext,
                                                   ConditionEventHandlerInfo conditionInfo,
                                                   CommonEventHandlerHelper commonHelper) {
        List<TransitionKey> keyList = conditionInfo.getObjectType().stream().map(objectType ->
                new TransitionKey(conditionInfo.getFromState(), conditionInfo.getToState(), objectType))
                .collect(Collectors.toList());
        String contextName = conditionInfo.getFromState() + ":" + conditionInfo.getToState() + ":"
                + conditionInfo.getObjectType().toString();
        String location = StringUtils.joinWith("/", moduleContext.getDeployedAt(), conditionInfo.getHandler());
        keyList.forEach(key -> {
            conditionInfo.setObjectType(Collections.singletonList(key.getObjectType()));
            JsConditionHandler jsConditionHandler = new JsConditionHandler(location, conditionInfo,
                    createGraalContextPool(contextName));
            commonHelper.getConditions().put(key, jsConditionHandler);
        });
        return Completable.complete();
    }

    /**
     * Reads the JsYml data and builds transition action handlers.
     *
     * @param moduleContext     Module information
     * @param transitionRecords list of from state, to state, object types
     * @param commonHelper      Contains maps to populate to register common helpers
     * @return Completable of operation
     */
    private Completable buildJsTransitionActionHandlers(ModuleContext moduleContext,
                                                        List<ScanRecord> transitionRecords,
                                                        CommonEventHandlerHelper commonHelper) {
        return Single.just(transitionRecords).flatMapCompletable(
                transitions -> Observable.fromIterable(transitions).map(JsTransitionEventScanRecord.class::cast)
                        .flatMapCompletable(transitionInfo -> registerJsTransitionHandler(moduleContext,
                                transitionInfo.getTransitionEventHandlerInfo(), commonHelper)
                                // ignore the error if handlers fail to register
                                .onErrorComplete())).doOnComplete(() -> defaultLogger
                .info("Total {} Transition Action Handlers registered: {}", getType(),
                        commonHelper.getTransitions().size()));
    }

    /**
     * Takes a single js transition info and adds it to the repo map.
     *
     * @param moduleContext  Module information
     * @param transitionInfo transition aspects
     * @param commonHelper   Contains maps to populate to register common helpers
     * @return Completable of operation
     */
    private Completable registerJsTransitionHandler(ModuleContext moduleContext,
                                                    TransitionEventHandlerInfo transitionInfo,
                                                    CommonEventHandlerHelper commonHelper) {
        List<TransitionKey> keyList = transitionInfo.getObjectType().stream().map(objectType ->
                new TransitionKey(transitionInfo.getFromState(), transitionInfo.getToState(), objectType))
                .collect(Collectors.toList());
        String contextName = transitionInfo.getFromState() + ":" + transitionInfo.getToState() + ":"
                + transitionInfo.getObjectType().toString();
        String location = StringUtils.joinWith("/", moduleContext.getDeployedAt(), transitionInfo.getHandler());
        keyList.forEach(key -> {
            transitionInfo.setObjectType(Collections.singletonList(key.getObjectType()));
            JsTransitionActionHandler jsTransitionHandler = new JsTransitionActionHandler(location,
                    transitionInfo, createGraalContextPool(contextName));
            commonHelper.getTransitions().put(key, jsTransitionHandler);
        });
        return Completable.complete();
    }
}
