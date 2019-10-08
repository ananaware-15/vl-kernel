package com.tracelink.dnp.sdk.eventHandlers.testClasses;

import com.tracelink.dnp.sdk.TLApplicationVerticle;
import io.reactivex.Completable;

public class BootVerticle extends TLApplicationVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected Completable onStartup() {
        System.out.println("Hello from com.tracelink.dnp.sdk.eventHandlers.testClasses.BootVerticle");
        return Completable.complete();
    }

    @Override
    protected String getBasePackage() {
        return "com.tracelink.dnp.sdk.eventHandlers.testClasses";
    }
}
