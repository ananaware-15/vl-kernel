package com.tracelink.dnp.sdk.eventHandlers.testClasses;

import com.tracelink.dnp.sdk.TLApplicationVerticle;

public class BootVerticle extends TLApplicationVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected void onStartup() {
        System.out.println("Hello from com.tracelink.dnp.sdk.eventHandlers.testClasses.BootVerticle");
    }

    @Override
    protected String getBasePackage() {
        return "com.tracelink.dnp.sdk.eventHandlers.testClasses";
    }
}
