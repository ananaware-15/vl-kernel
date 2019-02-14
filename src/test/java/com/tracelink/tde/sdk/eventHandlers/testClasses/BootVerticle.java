package com.tracelink.tde.sdk.eventHandlers.testClasses;

import com.tracelink.tde.sdk.TLApplicationVerticle;

public class BootVerticle extends TLApplicationVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected void run() {
        System.out.println("Hello from com.tracelink.tde.sdk.eventHandlers.testClasses.BootVerticle");
    }

    @Override
    protected void stopDelegates() throws Exception {

    }

    @Override
    protected void initializeDelegates() {

    }

    @Override
    protected String getBasePackage() {
        return "com.tracelink.tde.sdk.eventHandlers.testClasses";
    }


}
