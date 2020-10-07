package com.tracelink.dnp.sdk.module;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;

import java.util.Optional;
import java.util.Set;

public class DnpApplicationModuleHolder implements TLApplicationModuleHolder {
    private final DnpApplicationModule applicationModule;
    private boolean linking = false;
    private Set<String> linkingOff = Sets.newHashSet();

    /**
     * Construct DnpApplicationModuleHolder.
     *
     * @param applicationModule - DNP application module
     */
    public DnpApplicationModuleHolder(DnpApplicationModule applicationModule) {
        this.applicationModule = applicationModule;

        Optional.ofNullable(applicationModule.getClass().getAnnotation(TLApplicationModule.class))
                .ifPresent(mod -> {
                    this.linking = mod.linking();
                    this.linkingOff = Sets.newHashSet(mod.linkingOff());
                });
    }

    private Try<DnpContext> getContext(TLContext context) {
        return Try.of(() -> (DnpContext) context)
                .onFailure(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContext.class.getName(), ex));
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
