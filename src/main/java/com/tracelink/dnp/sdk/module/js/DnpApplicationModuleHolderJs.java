package com.tracelink.dnp.sdk.module.js;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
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

import java.util.Set;

public class DnpApplicationModuleHolderJs implements TLApplicationModuleHolder {
    private final String applicationModuleName;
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

        this.applicationModuleName = moduleContext.getModuleName();
        this.graalContextPool = graalContextPool;
        this.jsModule = new JsModule(StringUtils.join(moduleContext.getDeployedAt(), "/", mod.getModuleFileName()));
        this.dataObjects = Try.of(() -> Iterables.concat(mod.getDataObjects().getTypes(),
                mod.getDataObjects().getRelationships()))
                .map(ImmutableSet::copyOf)
                .orElse(ImmutableSet.<String>builder().build());
        this.nonPersistentObject = ImmutableSet.copyOf(mod.getNonPersistentObject());
        this.linking = mod.isLinking();
        this.linkingOff = ImmutableSet.copyOf(mod.getLinkingOff());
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
        return getContext(context).flatMapCompletable(jsModule::onStart);
    }

    @Override
    public Completable onFinish(TLContext context) {
        return getContext(context).flatMapCompletable(jsModule::onFinish);
    }

    @Override
    public String toString() {
        return "Application Module: " + applicationModuleName;
    }

    private class JsModule extends JsEntity {

        /**
         * @param sourceCodeLocation the location of java script source code.
         */
        public JsModule(String sourceCodeLocation) {
            super(sourceCodeLocation);
        }

        public Completable onStart(DnpContextJs dnpContextJs) {
            return asyncExecute(graalContextPool, dnpContextJs, "onStart", dnpContextJs)
                    .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                    .doOnError(ex -> dnpContextJs.log().error("Failed to start app module", ex))
                    .ignoreElement();
        }

        public Completable onFinish(DnpContextJs dnpContextJs) {
            return asyncExecute(graalContextPool, dnpContextJs, "onFinish", dnpContextJs)
                    .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                    .doOnError(ex -> dnpContextJs.log().error("Failed to finish app moodule", ex))
                    .ignoreElement();
        }

        private Single<String> ignoreUnsupportedOperationException(Throwable throwable) {
            return throwable instanceof UnsupportedOperationException ? Single.just("") : Single.error(throwable);
        }
    }
}
