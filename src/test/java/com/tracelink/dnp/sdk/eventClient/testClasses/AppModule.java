package com.tracelink.dnp.sdk.eventClient.testClasses;

import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import io.reactivex.Completable;

@TLApplicationModule
public class AppModule implements DnpApplicationModuleRx {

    @Override
    public Completable start(DnpContextRx context) {
        return Completable.fromAction(() -> context.log().info("AppModule starting"));
    }
}
