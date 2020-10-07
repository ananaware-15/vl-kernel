package com.tracelink.dnp.sdk.module.rx;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;

import java.util.Optional;
import java.util.Set;

public class DnpApplicationModuleHolderRx implements TLApplicationModuleHolder {
    private final DnpApplicationModuleRx applicationModule;
    private boolean linking = false;
    private Set<String> linkingOff = Sets.newHashSet();

    /**
     * Construct DnpApplicationModuleHolderRx.
     *
     * @param applicationModule - DNP application module RX
     */
    public DnpApplicationModuleHolderRx(DnpApplicationModuleRx applicationModule) {
        this.applicationModule = applicationModule;

        Optional.ofNullable(applicationModule.getClass().getAnnotation(TLApplicationModule.class))
                .ifPresent(mod -> {
                    this.linking = mod.linking();
                    this.linkingOff = Sets.newHashSet(mod.linkingOff());
                });
    }

    private Try<DnpContextRx> getContext(TLContext context) {
        return Try.of(() -> (DnpContextRx) context)
                .onFailure(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContextRx.class.getName(), ex));
    }

    @Override
    public boolean linking() {
        return linking;
    }

    @Override
    public Set<String> linkingOff() {
        return linkingOff;
    }

    @Override
    public Completable onStart(TLContext context) {
        return getContext(context).andThen(applicationModule::onStart).toMaybe().ignoreElement();
    }

    @Override
    public Completable onFinish(TLContext context) {
        return getContext(context).andThen(applicationModule::onFinish).toMaybe().ignoreElement();
    }

    @Override
    public String toString() {
        return "Application Module: " + applicationModule.getClass().getName();
    }
}
