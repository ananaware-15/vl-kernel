package com.tracelink.dnp.sdk.module.js;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.appregister.ModuleScanRecord;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.Set;
import java.util.function.Function;

import static org.apache.commons.collections4.ListUtils.emptyIfNull;

public class DnpApplicationModuleHolderJs implements TLApplicationModuleHolder {
    private final String appModuleName;
    private final JsAppModuleEntity jsModule;
    private final Set<String> dataObjects;
    private final Set<String> nonPersistentObject;
    private final boolean linking;
    private final Set<String> linkingOff;

    /**
     * Construct DnpApplicationModuleHolderJs.
     *
     * @param moduleContext - Module context
     * @param record        - Scan record
     * @param poolSupplier  - Graal context pool supplier
     */
    public DnpApplicationModuleHolderJs(ModuleContext moduleContext,
                                        ModuleScanRecord record,
                                        Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        var mod = record.getModuleAnnotation();

        this.appModuleName = moduleContext.getModuleName();
        this.jsModule = new JsAppModuleEntity(moduleContext, mod.getModuleFileName(), poolSupplier);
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

    public JsEntity getEntity() {
        return jsModule;
    }

    @Override
    public String loggerName() {
        return jsModule.getLoggerName();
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
                .doOnError(ex -> context.log().error("Error while executing onStart of " + appModuleName, ex));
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

}
