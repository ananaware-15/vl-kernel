package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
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
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.SchemasRepo.loadJsSchemasToCacheRepo;
import static com.tracelink.dnp.sdk.utils.JsUtils.JS_DIRECTORY;

public class DnpApplicationVerticleDelegateJs extends DnpBaseApplicationVerticleDelegate {

    DnpApplicationVerticleDelegateJs(TLApplicationVerticle parent) {
        super(parent);
        FileMonitor.getInstance().initialize(parent.getVertx(), JS_DIRECTORY, parent.baseLogger);
    }

    @Override
    Completable loadSchemasToCacheRepo(ModuleContext moduleContext, List<Class> classes) {
        return JsUtils.getModulesInfo(JS_DIRECTORY)
                .map(Map::keySet)
                .toSingle()
                .flatMapCompletable(modulesList -> Observable.fromIterable(modulesList)
                        .flatMapCompletable(moduleName -> loadJsSchemasToCacheRepo(moduleContext,
                                StringUtils.joinWith("/", JS_DIRECTORY, moduleName),
                                parent.getRxVertx(),
                                defaultLogger))
                        .doOnError(error -> defaultLogger.error("Failed to load " + getType() + " schemas ", error)))
                .doOnError(error -> defaultLogger.error("Failed " + getType() + " schema loading ", error))
                .doOnComplete(() -> defaultLogger.info("Successfully loaded {} schemas", getType()));
    }

    private GraalContextPool createGraalContextPool() {
        return GraalContextPool.builder()
                .withEngine(new GraalEngine(getVertex(), defaultLogger))
                .withModuleContext(parent.moduleContext)
                .build(GraalContextPoolBuilder.PoolType.BOTTOMLESS);
    }

    @Override
    protected Type getType() {
        return Type.DnpJs;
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
                .buildJs();
    }

    @Override
    Single<TLEventProcessor> createProcessor(Class clazz, JsonObject configMapAsJsonObject) {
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
    protected Single<TLApplicationModuleHolder> createModule(Class clazz) {
        throw new NotImplementedException("The " + this.getClass().getName()
                + " does not implement createModule method based on a class");
    }

    protected Completable registerEventHandlers(JsonObject configMapAsJsonObject,
                                                List<Class> handlersClasses) {
        return JsUtils.getModulesInfo(JS_DIRECTORY)
                .peek(this::prefixHandlersPathWithModuleName)
                .map(Map::values)
                .map(ymls -> ymls.stream()
                        .map(DnpJsYml::getHandlers)
                        .flatMap(List::stream)
                        .collect(Collectors.toList())
                ).toSingle()
                .flatMapCompletable(handlersInfo -> Observable.fromIterable(handlersInfo)
                        .flatMapCompletable(handlerInfo ->
                                createAndRegisterProcessor(handlerInfo, configMapAsJsonObject)
                                        // ignore the error if handlers fail to register
                                        .onErrorComplete()))
                .doOnComplete(() -> defaultLogger.info("Total {} Event Handlers registered: {}",
                        getType(), eventProcessors.size()));
    }

    private Map<String, DnpJsYml> prefixHandlersPathWithModuleName(Map<String, DnpJsYml> modulesInfoMap) {
        modulesInfoMap.forEach((moduleName, handlerInfo) ->
                handlerInfo.getHandlers().forEach(hinfo -> {
                    if (!hinfo.getHandler().startsWith(moduleName)) {
                        hinfo.setHandler(moduleName + "/" + hinfo.getHandler());
                    }
                }));
        return modulesInfoMap;
    }

    private Completable createAndRegisterProcessor(DnpJsYml.JsHandlerInfo handlerInfo,
                                                   JsonObject configMapAsJsonObject) {
        return Single.just(handlerInfo)
                .flatMap(hInfo -> new DnpEventProcessorBuilder()
                        .withJsHandlerInfo(hInfo)
                        .withJsContextPool(createGraalContextPool())
                        .withVertx(getVertex())
                        .withModuleConfig(configMapAsJsonObject)
                        .withModuleContext(parent.moduleContext)
                        .withThreadPool(TLBaseVerticle.threadPool)
                        .withVaultKeyLoader(parent.getVaultKeyLoader())
                        .withLicensePlate(defaultLogger.getLicensePlate())
                        .buildJs(parent.moduleContext.getPrefix()))
                .doOnSuccess(eventProcessors::add)
                .flatMapCompletable(processor -> processor.register(startupContext))
                .doOnError(ex -> defaultLogger.error("failed to register " + getType()
                        + " event handler, error: ", ex))
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }

    protected Completable registerApplicationModules(ModuleContext moduleContext, List<Class> modulesClasses) {
        return JsUtils.getModulesInfo(JS_DIRECTORY)
                .map(Map::keySet)
                .toSingle()
                .flatMapCompletable(modulesList -> Observable.fromIterable(modulesList)
                        .flatMapCompletable(moduleName ->
                                Single.just(new DnpApplicationModuleHolderJs(moduleName, createGraalContextPool()))
                                        .map(appModuleHolders::add)
                                        .ignoreElement()
                                        .doOnError(error ->
                                                defaultLogger.error("Failed to register JS module ", error))))
                .doOnComplete(() ->
                        defaultLogger.debug("Total {} Application Modules registered: {}",
                                getType(), appModuleHolders.size()));
    }
}
