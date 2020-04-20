package com.tracelink.dnp.sdk.module.rx;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;

public class DnpApplicationModuleHolderRx implements TLApplicationModuleHolder {
    private final DnpApplicationModuleRx applicationModule;

    public DnpApplicationModuleHolderRx(DnpApplicationModuleRx applicationModule) {
        this.applicationModule = applicationModule;
    }

    private Try<DnpContextRx> getContext(TLContext context) {
        return Try.of(() -> (DnpContextRx) context)
                .onFailure(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContextRx.class.getName(), ex));
    }

    @Override
    public void onStart(TLContext context) {
        getContext(context).andThen(applicationModule::onStart).get();
    }

    @Override
    public void onFinish(TLContext context) {
        getContext(context).andThen(applicationModule::onFinish).get();
    }

    @Override
    public String toString() {
        return "Application Module: " + applicationModule.getClass().getName();
    }
}
