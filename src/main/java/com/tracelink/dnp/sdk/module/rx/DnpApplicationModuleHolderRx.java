package com.tracelink.dnp.sdk.module.rx;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.module.common.JavaApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;

public class DnpApplicationModuleHolderRx extends JavaApplicationModuleHolder implements TLApplicationModuleHolder {
    private final DnpApplicationModuleRx applicationModule;

    /**
     * Construct DnpApplicationModuleHolderRx.
     *
     * @param applicationModule - DNP application module RX
     */
    public DnpApplicationModuleHolderRx(DnpApplicationModuleRx applicationModule) {
        super(applicationModule.getClass());
        this.applicationModule = applicationModule;
    }

    private Try<DnpContextRx> getContext(TLContext context) {
        return Try.of(() -> (DnpContextRx) context)
                .onFailure(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContextRx.class.getName(), ex));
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
}
