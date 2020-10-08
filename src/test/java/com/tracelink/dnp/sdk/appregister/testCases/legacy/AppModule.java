package com.tracelink.dnp.sdk.appregister.testCases.legacy;

import com.tracelink.dnp.api.ApplicationModule;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.context.Context;

@TLApplicationModule
public class AppModule implements ApplicationModule {

    @Override
    public void onStart(Context context) {
    }

    @Override
    public void onFinish(Context context) {
    }
}
