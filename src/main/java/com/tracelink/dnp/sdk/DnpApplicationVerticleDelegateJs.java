package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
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
import com.tracelink.dnp.sdk.models.js.DnpJsYml;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.js.DnpApplicationModuleHolderJs;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.JsUtils.JS_DIRECTORY;

public class DnpApplicationVerticleDelegateJs extends DnpBaseApplicationVerticleDelegate {

    private GraalContextPoolBuilder.PoolType poolType;
    private boolean logPoolCreate = true;
    private DnpJsYml moduleDefinition = null;

    DnpApplicationVerticleDelegateJs(TLApplicationVerticle parent) {
        super(parent);

        FileMonitor.getInstance().initialize(parent.getVertx(), JS_DIRECTORY, defaultLogger);
        processConfigChange(parent.moduleContext.getConfigMap());
    }

    @Override
    protected Single<TLApplicationVerticle.InternalDelegate> initialize(ModuleContext moduleContext) {
        return super.initialize(moduleContext)
                .flatMap(x -> JsUtils.loadModuleDefinition(moduleContext.getDeployedAt()))
                .doOnSuccess(def -> moduleDefinition = def)
                .map(x -> this);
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

    @Override
    Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<Class> classes) {
        return Completable.defer(() ->
                SchemasRepo.getInstance(parent.getRxVertx(), defaultLogger).loadJsSchemasToCacheRepo(moduleContext))
                .doOnError(error -> defaultLogger.error("Failed to load " + getType() + " schemas", error))
                .doOnComplete(() -> defaultLogger.info("Successfully loaded {} schemas", getType()));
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

    @Override
    protected Type getType() {
        return Type.DnpJs;
    }

    @Override
    protected Single<TLApplicationModuleHolder> createModule(Class clazz) {
        throw new NotImplementedException("The " + this.getClass().getName()
                + " does not implement createModule method based on a class");
    }

    @Override
    Single<TLEventProcessor> createEventProcessor(Class clazz, JsonObject configMapAsJsonObject) {
        throw new NotImplementedException("The " + this.getClass().getName()
                + " does not implement createProcessor method based on class");
    }

    /**
     * The abstract method for reactive and non-reactive DnpApplicationVerticleDelegate
     * to create different type of message handler processor
     *
     * @param clazz                 - message handler class
     * @param configMapAsJsonObject - module config
     * @return Single of TLMessageProcessor
     */
    @Override
    Single<TLMessageProcessor> createMessageProcessor(Class clazz, JsonObject configMapAsJsonObject) {
        throw new NotImplementedException("The " + this.getClass().getName()
                + " does not implement createMessageProcessor method based on class");
    }

    @Override
    protected Completable registerApplicationModules(ModuleContext moduleContext, List<Class> modulesClasses) {
        return Try.ofNullable(moduleDefinition)
                .map(def -> def.getModuleAnnotationData().getEntry())
                .toSingle()
                .map(appModuleFile -> new DnpApplicationModuleHolderJs(moduleContext,
                        appModuleFile, createGraalContextPool(moduleContext.getModuleName())))
                .map(appModuleHolders::add)
                .ignoreElement()
                .doOnError(error -> defaultLogger.error("Failed to register JS module ", error))
                .doOnComplete(() -> defaultLogger.debug("Registered {} {} Application Modules for module {}",
                        appModuleHolders.size(), getType(), moduleContext.getModuleName()));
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
    protected Completable registerEventHandlers(JsonObject configMapAsJsonObject,
                                                List<Class> handlersClasses) {

        return Try.ofNullable(moduleDefinition)
                .map(DnpJsYml::getHandlers)
                .toSingle()
                .flatMapCompletable(handlersInfo -> Observable.fromIterable(handlersInfo)
                        .flatMapCompletable(handlerInfo ->
                                createAndRegisterProcessor(handlerInfo, configMapAsJsonObject)
                                        // ignore the error if handlers fail to register
                                        .onErrorComplete()))
                .doOnComplete(() -> defaultLogger.info("Total {} Event Handlers registered: {}",
                        getType(), eventProcessors.size()));
    }

    private Completable createAndRegisterProcessor(DnpJsYml.JsHandlerInfo handlerInfo,
                                                   JsonObject configMapAsJsonObject) {
        return Single.just(handlerInfo)
                .flatMap(hInfo -> new DnpEventProcessorBuilder()
                        .withJsHandlerInfo(hInfo)
                        .withJsContextPoolSupplier(this::createGraalContextPool)
                        .withVertx(getVertex())
                        .withOpaClient(parent.getOpaClient())
                        .withModuleConfig(configMapAsJsonObject)
                        .withModuleContext(parent.moduleContext)
                        .withThreadPool(TLBaseVerticle.threadPool)
                        .withVaultKeyLoader(parent.getVaultKeyLoader())
                        .withMemcachedClientDelegateMap(parent.getMemcachedClientDelegateMap())
                        .withLicensePlate(defaultLogger.getLicensePlate())
                        .withPolicyLoader(parent.getPolicyLoader())
                        .buildJs(parent.moduleContext.getPrefix()))
                .doOnSuccess(eventProcessors::add)
                .flatMapCompletable(processor -> processor.register(startupContext))
                .doOnError(ex -> defaultLogger.error("failed to register " + getType()
                        + " event handler, error: ", ex))
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }
}
