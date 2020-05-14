package com.tracelink.dnp.sdk.module.common;

import com.tracelink.dnp.api.context.TLContext;

public interface TLApplicationModuleHolder {

    void onStart(TLContext context);

    void onFinish(TLContext context);
}
