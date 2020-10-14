package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.appregister.JsEventScanRecord;
import com.tracelink.dnp.sdk.appregister.JsModuleScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.graal.FileMonitor;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.js.DnpApplicationModuleHolderJs;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.NotImplementedException;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.JsUtils.JS_DIRECTORY;

public class DnpApplicationVerticleDelegateJs extends DnpBaseApplicationVerticleDelegate {

    private GraalContextPoolBuilder.PoolType poolType;
    private boolean logPoolCreate = true;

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
            //if the debuggingSource option is present then enable the debugger
            var jsOptions = MapUtils.getMap(configMap, "jsContextOptions");
            boolean enableDebugging = Objects.nonNull(jsOptions) && jsOptions.containsKey("debuggingSource");
            if (enableDebugging) {
                poolType = GraalContextPoolBuilder.PoolType.SINGLETON;
            } else {
                poolType = GraalContextPoolBuilder.PoolType.BOTTOMLESS;
            }
        } else {
            poolType = GraalContextPoolBuilder.PoolType.STANDARD;
        }

        FileMonitor.getInstance().enable(hotReload);
        defaultLogger.info("JS application verticle configured : hotReload=[{}] contextPoolType=[{}]",
                hotReload, poolType);

        var poolOverrides = configMap.entrySet().stream()
                .filter(es -> es.getKey().startsWith("jsContext"))
                .map(es -> String.format("%s=[%s]", es.getKey(), es.getValue()))
                .collect(Collectors.toList());

        if (!poolOverrides.isEmpty()) {
            defaultLogger.info("Using JS context pool config overrides: " + String.join(", ", poolOverrides));
        }

        logPoolCreate = true;
    }

    GraalContextPoolBuilder.PoolType getPoolType() {
        return poolType;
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
                .map(JsEventScanRecord::getHandlerInfo)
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
        return Single.error(new NotImplementedException("JavaScript message handlers not yet supported"));
    }

    private GraalContextPool createGraalContextPool(String name) {
        var pool = GraalContextPool.builder()
                .withEngine(new GraalEngine(getVertex(), defaultLogger))
                .withModuleContext(parent.moduleContext)
                .withName(name)
                .withLogger(defaultLogger)
                .build(poolType);

        if (logPoolCreate) {
            defaultLogger.info("Created context pool with config: {}", Json.encode(pool.getConfig()));
            logPoolCreate = false;
        }

        return pool;
    }
}
