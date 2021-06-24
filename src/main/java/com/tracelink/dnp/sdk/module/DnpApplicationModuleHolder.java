package com.tracelink.dnp.sdk.module;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.sdk.module.common.JavaApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;

public class DnpApplicationModuleHolder extends JavaApplicationModuleHolder implements TLApplicationModuleHolder {
    private final DnpApplicationModule applicationModule;

    /**
     * Construct DnpApplicationModuleHolder.
     *
     * @param applicationModule - DNP application module
     */
    public DnpApplicationModuleHolder(DnpApplicationModule applicationModule) {
        super(applicationModule.getClass());
        this.applicationModule = applicationModule;
    }

    private Try<DnpContext> getContext(TLContext context) {
        return Try.ofNullable(context)
                .mapException(ex -> new IllegalArgumentException("Context cannot be null"))
                .mapTry(DnpContext.class::cast)
                .onFailure(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContext.class.getName(), ex));
    }

    @Override
    public Completable onStart(TLContext context) {
        return getContext(context).andThen(applicationModule::onStart).toMaybe().ignoreElement()
                .doOnError(ex -> context.log().error("Error while executing onStart of " + appModuleName, ex))
                .onErrorComplete();
    }

    @Override
    public Completable onConfigChange(TLContext context) {
        return getContext(context).andThen(applicationModule::onConfigChange).toMaybe().ignoreElement()
                .doOnError(ex -> context.log().error("Error while executing onConfigChange of " + appModuleName, ex))
                .onErrorComplete();

    }

    @Override
    public Completable onFinish(TLContext context) {
        return getContext(context).andThen(applicationModule::onFinish).toMaybe().ignoreElement()
                .doOnError(ex -> context.log().error("Error while executing onFinish of " + appModuleName, ex))
                .onErrorComplete();
    }

    @Override
    public Completable onHealthCheck(TLContext context) {
        return getContext(context).andThen(applicationModule::healthCheck).toMaybe().ignoreElement()
                .doOnError(ex -> context.log().error("Error while executing healthcheck of " + appModuleName, ex));
    }

    @Override
    public String toString() {
        return "Application Module: " + appModuleName;
    }
}
