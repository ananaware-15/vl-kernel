package com.tracelink.dnp.sdk;

import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientsRxCache;
import io.reactivex.Completable;

import java.util.List;

final class DnpApplicationVerticleDelegateRx extends InternalDelegate {

    DnpApplicationVerticleDelegateRx(TLApplicationVerticle parent) {
        super(parent);
        TLDBClientsRxCache.getInstance().init(getVertex());
    }

    @Override
    Completable registerEventsAndAppModules(ModuleContext moduleContext,
                                            List<Class> handlersClasses,
                                            List<Class> modulesClasses) {
        return Completable.complete();
    }

    @Override
    Completable onStartup() {
        return Completable.complete();
    }

    @Override
    Completable onStop() {
        return Completable.complete();
    }

    @Override
    Completable rxUnRegisterConsumers() {
        return Completable.complete();
    }
}
