package com.tracelink.tde.sdk.eventClient.testClasses;

import com.tracelink.tde.sdk.TLApplicationVerticle;

public class BootVerticle extends TLApplicationVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected void onStartup() {
        System.out.println("Hello from com.tracelink.tde.sdk.eventClient.testClasses. Boot Verticle");
    }

    @Override
    protected String getBasePackage() {
        return "com.tracelink.tde.sdk.eventClient.testClasses";
    }


}
