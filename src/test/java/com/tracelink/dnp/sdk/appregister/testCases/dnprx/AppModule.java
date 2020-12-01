package com.tracelink.dnp.sdk.appregister.testCases.dnprx;

import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import io.reactivex.Completable;

@TLApplicationModule
public class AppModule implements DnpApplicationModuleRx {

    @Override
    public Completable onStart(DnpContextRx dnpContextRx) {
        return null;
    }

    @Override
    public Completable onFinish(DnpContextRx dnpContextRx) {
        return null;
    }
}
