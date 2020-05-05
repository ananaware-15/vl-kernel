package com.tracelink.dnp.sdk.module.common;

import com.tracelink.dnp.api.context.TLContext;

public interface TLApplicationModuleHolder {

    public abstract void onStart(TLContext context);

    public abstract void onFinish(TLContext context);
}
