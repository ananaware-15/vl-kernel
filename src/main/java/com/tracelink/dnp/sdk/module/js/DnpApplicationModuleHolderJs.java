package com.tracelink.dnp.sdk.module.js;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsEntity;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;

public class DnpApplicationModuleHolderJs implements TLApplicationModuleHolder {
    private final String applicationModuleName;
    private final JsEntity jsEntity;

    public DnpApplicationModuleHolderJs(String applicationModuleName, String sourceFileLocation) {
        this.applicationModuleName = applicationModuleName;
        this.jsEntity = new JsEntity(sourceFileLocation);
    }

    private Try<DnpContextJs> getContext(TLContext context) {
        return Try.of(() -> (DnpContextJs) context)
                .onFailure(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContextJs.class.getName(), ex));
    }

    public String getApplicationModuleName() {
        return applicationModuleName;
    }

    public JsEntity getJsEntity() {
        return jsEntity;
    }

    @Override
    public void onStart(TLContext context) {
        getContext(context)
                .andThen(ctx -> this.jsEntity.execute(ctx.getContext(), "onStart", ctx))
                .get();
    }

    @Override
    public void onFinish(TLContext context) {
        getContext(context)
                .andThen(ctx -> this.jsEntity.execute(ctx.getContext(), "onFinish", ctx))
                .get();
    }

    @Override
    public String toString() {
        return "Application Module: " + applicationModuleName;
    }
}
