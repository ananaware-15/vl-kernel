package com.tracelink.dnp.sdk.eventClient.testClasses;

import com.tracelink.dnp.sdk.TLApplicationVerticle;
import io.reactivex.Completable;

public class BootVerticle extends TLApplicationVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected String getBasePackageForEvents() {
        return "com.tracelink.dnp.sdk.eventClient.testClasses";
    }


}
