package com.tracelink.dnp.sdk.module.js;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.appregister.ModuleScanRecord;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.polyglot.ApplicationEntity;
import com.tracelink.dnp.sdk.polyglot.ApplicationEntityProvider;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static org.apache.commons.collections4.ListUtils.emptyIfNull;

public class DnpApplicationModuleHolderJs implements TLApplicationModuleHolder, ApplicationEntityProvider {
    private static final String ON_START_FUNC = "onStart";
    private static final String ON_CONFIG_FUNC = "onConfigChange";
    private static final String ON_FINISH_FUNC = "onFinish";
    private static final String ON_HEALTH_CHECK_FUNC = "onHealthCheck";
    private static final List<String> DEFAULT_EXPORTS =
            Lists.newArrayList(ON_START_FUNC, ON_CONFIG_FUNC, ON_FINISH_FUNC, ON_HEALTH_CHECK_FUNC);

    private final String appModuleName;
    private final JsAppModuleEntity jsModule;
    private final Set<String> dataObjects;
    private final Set<String> nonPersistentObject;
    private final boolean linking;
    private final Set<String> linkingOff;
    private final ApplicationCoordinator coordinator;
    private final JavaScriptAppModuleEntity entity;

    /**
     * Construct DnpApplicationModuleHolderJs.
     *
     * @param moduleContext - Module context
     * @param record        - Scan record
     * @param coordinator   - Application coordinator
     * @param poolSupplier  - Graal context pool supplier
     */
    public DnpApplicationModuleHolderJs(ModuleContext moduleContext,
                                        ModuleScanRecord record,
                                        ApplicationCoordinator coordinator,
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

        this.coordinator = coordinator;
        this.entity = new JavaScriptAppModuleEntity(moduleContext, mod.getModuleFileName(), DEFAULT_EXPORTS);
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
    public ApplicationEntity<?> getApplicationEntity() {
        return entity;
    }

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
                .flatMapCompletable(this::onStart)
                .onErrorResumeNext(DnpApplicationModuleHolderJs::ignoreUnsupportedOperationException)
                .doOnError(ex -> context.log().error("Error while executing onStart of " + appModuleName, ex));
    }

    private Completable onStart(DnpContextJs context) {
        if (JsLanguageProvider.isUseNewJavaScript(context)) {
            return coordinator.executeEntity(entity, context, 0L, ON_START_FUNC, context)
                    .ignoreElement();
        } else {
            return jsModule.onStart(context);
        }
    }

    @Override
    public Completable onConfigChange(TLContext context) {
        return getContext(context)
                .flatMapCompletable(this::onConfigChange)
                .onErrorResumeNext(DnpApplicationModuleHolderJs::ignoreUnsupportedOperationException)
                .doOnError(ex -> context.log().error("Error while executing onConfigChange of " + appModuleName, ex))
                .onErrorComplete();
    }

    private Completable onConfigChange(DnpContextJs context) {
        if (JsLanguageProvider.isUseNewJavaScript(context)) {
            return coordinator.executeEntity(entity, context, 0L, ON_CONFIG_FUNC, context)
                    .ignoreElement();
        } else {
            return jsModule.onConfigChange(context);
        }
    }

    @Override
    public Completable onFinish(TLContext context) {
        return getContext(context)
                .flatMapCompletable(this::onFinish)
                .onErrorResumeNext(DnpApplicationModuleHolderJs::ignoreUnsupportedOperationException)
                .doOnError(ex -> context.log().error("Error while executing onFinish of " + appModuleName, ex))
                .onErrorComplete();
    }

    private Completable onFinish(DnpContextJs context) {
        if (JsLanguageProvider.isUseNewJavaScript(context)) {
            return coordinator.executeEntity(entity, context, 0L, ON_FINISH_FUNC, context)
                    .ignoreElement();
        } else {
            return jsModule.onFinish(context);
        }
    }

    @Override
    public Completable onHealthCheck(TLContext context) {
        return getContext(context)
                .flatMapCompletable(this::onHealthCheck)
                .onErrorResumeNext(DnpApplicationModuleHolderJs::ignoreUnsupportedOperationException)
                .doOnError(ex -> context.log().error("Error while executing onHealthCheck of " + appModuleName, ex));
    }

    private Completable onHealthCheck(DnpContextJs context) {
        if (JsLanguageProvider.isUseNewJavaScript(context)) {
            return coordinator.executeEntity(entity, context, 0L, ON_HEALTH_CHECK_FUNC, context)
                    .ignoreElement();
        } else {
            return jsModule.onHealthCheck(context);
        }
    }

    @Override
    public String toString() {
        return "Application Module: " + appModuleName;
    }

    private static Completable ignoreUnsupportedOperationException(Throwable throwable) {
        return throwable instanceof UnsupportedOperationException
                ? Completable.complete()
                : Completable.error(throwable);
    }
}
