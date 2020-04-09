package com.tracelink.dnp.sdk;

import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Completable;

final class DnpApplicationVerticleDelegateRx extends InternalDelegate {
    DnpApplicationVerticleDelegateRx(TLApplicationVerticle parent) {
        super(parent);
    }

    @Override
    Completable registerEventsAndAppModules(ModuleContext moduleContext, AnnotationProcessor annotationProcessor) {
        return null;
    }

    @Override
    Completable onStartup() {
        return null;
    }

    @Override
    Completable onStop() {
        return null;
    }

    @Override
    Completable rxUnRegisterConsumers() {
        return null;
    }
}
