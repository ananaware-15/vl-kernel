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
        return getContext(context).andThen(applicationModule::onStart).toMaybe().ignoreElement();
    }

    @Override
    public Completable onFinish(TLContext context) {
        return getContext(context).andThen(applicationModule::onFinish).toMaybe().ignoreElement();
    }

    @Override
    public String toString() {
        return "Application Module: " + applicationModule.getClass().getName();
    }

    @Override
    public Completable doHealthCheck(TLContext context) {
        return getContext(context).andThen(applicationModule::healthCheck).toMaybe().ignoreElement();
    }
}
