package com.tracelink.dnp.sdk.module.rx;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;

public class DnpApplicationModuleHolderRx implements TLApplicationModuleHolder {
    private final DnpApplicationModuleRx applicationModule;

    public DnpApplicationModuleHolderRx(DnpApplicationModuleRx applicationModule) {
        this.applicationModule = applicationModule;
    }

    private Try<DnpContextRx> getContext(TLContext context) {
        return Try.of(() -> (DnpContextRx) context)
                .onFailure(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContextRx.class.getName(), ex));
    }

    @Override
    public Completable onStart(TLContext context) {
        return getContext(context)
                .toSingle()
                .flatMapCompletable(context1 -> Completable.fromAction(() -> applicationModule.onStart(context1))
                        .doOnError(err -> context.log()
                                .error("Error while executing onStart method of DnpApplicationModuleRx", err))
                        .onErrorComplete()
                        .andThen(Completable.defer(() -> applicationModule.start(context1)))
                        .doOnError(err -> context.log()
                                .error("Error while executing start method of DnpApplicationModuleRx", err))
                        .onErrorComplete());
    }

    @Override
    public Completable onFinish(TLContext context) {
        return getContext(context)
                .toSingle()
                .flatMapCompletable(context1 -> Completable.fromAction(() -> applicationModule.onFinish(context1))
                        .doOnError(err -> context.log()
                                .error("Error while executing onStart method of DnpApplicationModuleRx", err))
                        .onErrorComplete()
                        .andThen(Completable.defer(() -> applicationModule.finish(context1)))
                        .doOnError(err -> context.log()
                                .error("Error while executing start method of DnpApplicationModuleRx", err))
                        .onErrorComplete());
    }

    @Override
    public String toString() {
        return "Application Module: " + applicationModule.getClass().getName();
    }
}
