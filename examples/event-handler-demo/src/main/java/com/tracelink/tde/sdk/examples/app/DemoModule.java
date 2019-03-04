package com.tracelink.tde.sdk.examples.app;


import com.tracelink.tde.api.ApplicationModule;
import com.tracelink.tde.api.annotation.TLApplicationModule;
import com.tracelink.tde.api.context.Context;

@TLApplicationModule
public class DemoModule implements ApplicationModule {

    @Override
    public void onStart(Context context) {
        System.out.println("IN DEMO MODULE START");
    }

    @Override
    public void onFinish(Context context) {
        System.out.println("IN DEMO MODULE STOP");
    }
}
