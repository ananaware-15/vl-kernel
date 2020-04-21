package com.tracelink.dnp.sdk.module;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;

public class DnpApplicationModuleHolder implements TLApplicationModuleHolder {
    private final DnpApplicationModule applicationModule;

    public DnpApplicationModuleHolder(DnpApplicationModule applicationModule) {
        this.applicationModule = applicationModule;
    }

    private Try<DnpContext> getContext(TLContext context) {
        return Try.of(() -> (DnpContext) context)
                .onFailure(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContext.class.getName(), ex));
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
