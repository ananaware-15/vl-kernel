package com.tracelink.dnp.sdk.TLAWSClient.testClasses;

import com.tracelink.dnp.sdk.TLApplicationVerticle;

public class BootVerticle extends TLApplicationVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected void onStartup() {
        System.out.println("Hello from com.tracelink.dnp.sdk.TLAWSClient.testClasses. Boot Verticle");
    }

    @Override
    protected String getBasePackage() {
        return "com.tracelink.dnp.sdk.TLAWSClient.testClasses";
    }


}
