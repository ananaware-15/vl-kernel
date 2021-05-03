package com.tracelink.dnp.sdk.module.js;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.appregister.JsModuleScanRecord;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Set;

import static org.apache.commons.collections4.ListUtils.emptyIfNull;

public class DnpApplicationModuleHolderJs implements TLApplicationModuleHolder {
    private final String appModuleName;
    private final JsModule jsModule;
    private final GraalContextPool graalContextPool;
    private final Set<String> dataObjects;
    private final Set<String> nonPersistentObject;
    private final boolean linking;
    private final Set<String> linkingOff;

    /**
     * Construct DnpApplicationModuleHolderJs.
     *
     * @param moduleContext    - Module context
     * @param graalContextPool - Graal context pool
     * @param record           - Scan record
     */
    public DnpApplicationModuleHolderJs(ModuleContext moduleContext,
                                        GraalContextPool graalContextPool,
                                        JsModuleScanRecord record) {
        var mod = record.getModuleAnnotation();

        this.appModuleName = moduleContext.getModuleName();
        this.graalContextPool = graalContextPool;
        this.jsModule = new JsModule(moduleContext, StringUtils.join(moduleContext.getDeployedAt(), "/",
                mod.getModuleFileName()), graalContextPool);
        this.dataObjects = Try.of(() ->
                Iterables.concat(emptyIfNull(mod.getDataObjects().getTypes()),
                        emptyIfNull(mod.getDataObjects().getRelationships())))
                .map(ImmutableSet::copyOf)
                .orElse(ImmutableSet.<String>builder().build());
        this.nonPersistentObject = ImmutableSet.of();
        this.linking = mod.isLinking();
        this.linkingOff = ImmutableSet.copyOf(emptyIfNull(mod.getLinkingOff()));
    }

    private Single<DnpContextJs> getContext(TLContext context) {
        return Try.ofNullable(context)
                .mapException(ex -> new IllegalArgumentException("Context cannot be null"))
                .mapTry(DnpContextJs.class::cast)
                .toSingle()
                .doOnError(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContextJs.class.getName(), ex));
    }

    @Override
    public Set<String> dataObjects() {
        return dataObjects;
    }

    @Override
    public Set<String> nonPersistentObject() {
        return nonPersistentObject;
    }

    @Override
    public boolean linking() {
        return linking;
    }

    @Override
    public Set<String> linkingOff() {
        return linkingOff;
    }

    @Override
    public Completable onStart(TLContext context) {
        return getContext(context)
                .flatMapCompletable(jsModule::onStart)
                .doOnError(ex -> context.log().error("Error while executing onStart of " + appModuleName, ex))
                .onErrorComplete();
    }

    @Override
    public Completable onConfigChange(TLContext context) {
        return getContext(context)
                .flatMapCompletable(jsModule::onConfigChange)
                .doOnError(ex -> context.log().error("Error while executing onConfigChange of " + appModuleName, ex))
                .onErrorComplete();
    }

    @Override
    public Completable onFinish(TLContext context) {
        return getContext(context)
                .flatMapCompletable(jsModule::onFinish)
                .doOnError(ex -> context.log().error("Error while executing onFinish of " + appModuleName, ex))
                .onErrorComplete();
    }

    @Override
    public Completable onHealthCheck(TLContext context) {
        return getContext(context).flatMapCompletable(jsModule::onHealthCheck)
                .doOnError(ex -> context.log().error("Error while executing onHealthCheck of " + appModuleName, ex));
    }

    @Override
    public String toString() {
        return "Application Module: " + appModuleName;
    }

    private static class JsModule extends JsEntity {

        private GraalContextPool graalContextPool;

        private static final String ON_START_FUNC = "onStart";
        private static final String ON_CONFIG_FUNC = "onConfigChange";
        private static final String ON_FINISH_FUNC = "onFinish";
        private static final String ON_HEALTH_CHECK_FUNC = "onHealthCheck";
        private static final List<String> DEFAULT_FUNC_EXPORTS =
                Lists.newArrayList(ON_START_FUNC, ON_CONFIG_FUNC, ON_FINISH_FUNC, ON_HEALTH_CHECK_FUNC);

        /**
         * @param sourceCodeLocation the location of java script source code.
         * @param moduleContext module context
         */
        public JsModule(ModuleContext moduleContext,
                String sourceCodeLocation,
                GraalContextPool pool) {
            super(sourceCodeLocation, DEFAULT_FUNC_EXPORTS, moduleContext);
            this.graalContextPool = pool;
        }

        public Completable onStart(DnpContextJs dnpContextJs) {
            return asyncExecute(graalContextPool, dnpContextJs, ON_START_FUNC, dnpContextJs)
                    .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                    .ignoreElement();
        }

        public Completable onConfigChange(DnpContextJs dnpContextJs) {
            return asyncExecute(graalContextPool, dnpContextJs, ON_CONFIG_FUNC, dnpContextJs)
                    .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                    .ignoreElement();
        }

        public Completable onFinish(DnpContextJs dnpContextJs) {
            return asyncExecute(graalContextPool, dnpContextJs, ON_FINISH_FUNC, dnpContextJs)
                    .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                    .ignoreElement();
        }

        public Completable onHealthCheck(DnpContextJs dnpContextJs) {
            return asyncExecute(graalContextPool, dnpContextJs, ON_HEALTH_CHECK_FUNC, dnpContextJs)
                    .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                    .ignoreElement();
        }

        private Single<String> ignoreUnsupportedOperationException(Throwable throwable) {
            return throwable instanceof UnsupportedOperationException ? Single.just("") : Single.error(throwable);
        }
    }
}
