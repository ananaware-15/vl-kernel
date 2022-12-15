package com.tracelink.dnp.sdk.appregister.testCases.dnp;

import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.module.DnpApplicationModule;

@TLApplicationModule
public class AppModule implements DnpApplicationModule {

    @Override
    public void onStart(DnpContext context) {
    }

    @Override
    public void onFinish(DnpContext context) {
    }
}
