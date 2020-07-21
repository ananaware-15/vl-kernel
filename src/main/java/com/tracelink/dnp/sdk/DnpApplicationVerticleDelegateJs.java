package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.js.DnpApplicationModuleHolderJs;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.utils.JsUtils.JS_DIRECTORY;

public class DnpApplicationVerticleDelegateJs extends DnpBaseApplicationVerticleDelegate {
    private final GraalContextPool graalContextPool;

    DnpApplicationVerticleDelegateJs(TLApplicationVerticle parent) {
        super(parent);
        this.graalContextPool = new GraalContextPool(
                new GraalEngine(getVertex(), defaultLogger),
                parent.moduleContext);
    }

    @Override
    protected Type getType() {
        return Type.DnpJs;
    }

    @Override
    protected TLContext createStartupContext(ModuleContext moduleContext, JsonObject configMapAsJsonObject) {
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.JS)
                .withVertx(getVertex())
                .withConfig(configMapAsJsonObject)
                .withLogger(defaultLogger)
                .withHeader(createStartupHeaders(moduleContext, configMapAsJsonObject))
                .withModuleContext(moduleContext)
                .buildJs()
                .init(this.graalContextPool.borrowContext().get());
    }

    @Override
    Single<TLEventProcessor> createProcessor(Class clazz, JsonObject configMapAsJsonObject) {
        throw new NotImplementedException("The " + this.getClass().getName()
                + " does not implement createProcessor method");
    }

    @Override
    protected Single<TLApplicationModuleHolder> createModule(Class clazz) {
        throw new NotImplementedException("The " + this.getClass().getName()
                + " does not implement createModule method");
    }

    protected Completable registerApplicationModules(ModuleContext moduleContext, List<Class> modulesClasses) {
        return JsUtils.getModulesInfo(JS_DIRECTORY)
                .map(Map::keySet)
                .toSingle()
                .flatMapCompletable(modulesList -> Observable.fromIterable(modulesList)
                        .flatMapCompletable(moduleName ->
                                Single.just(new DnpApplicationModuleHolderJs(moduleName,
                                        StringUtils.joinWith("/", JS_DIRECTORY, moduleName, "module.js")))
                                        .map(appModuleHolders::add)
                                        .ignoreElement()
                                        //TODO load schema for JS
                                        //.andThen(loadSchemasToCacheRepo(moduleContext, moduleName, defaultLogger))
                                        // ignore the error if modules fails to register or fail to load schemas,
                                        // move to next
                                        .onErrorComplete()))
                .doOnComplete(() ->
                        defaultLogger.debug("Total {} Application Modules registered: {}",
                                getType(), appModuleHolders.size()));
    }
}
