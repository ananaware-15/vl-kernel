package com.tracelink.dnp.sdk.module.rx;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.module.common.JavaApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;

public class DnpApplicationModuleHolderRx extends JavaApplicationModuleHolder implements TLApplicationModuleHolder {
    private final DnpApplicationModuleRx applicationModule;

    /**
     * Construct DnpApplicationModuleHolderRx.
     *
     * @param applicationModule - DNP application module RX
     */
    public DnpApplicationModuleHolderRx(DnpApplicationModuleRx applicationModule) {
        super(applicationModule.getClass());
        this.applicationModule = applicationModule;
    }

    private Single<DnpContextRx> getContext(TLContext context) {
        return Try.ofNullable(context)
                .mapException(ex -> new IllegalArgumentException("Context cannot be null"))
                .mapTry(DnpContextRx.class::cast)
                .toSingle()
                .doOnError(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContextRx.class.getName(), ex));
    }

    @Override
    public Completable onStart(TLContext context) {
        return getContext(context)
                .flatMapCompletable(context1 -> Completable.fromAction(() -> applicationModule.onStart(context1))
                        .doOnError(err -> context.log()
                                .error("Error while executing onStart of " + appModuleName, err))
                        .onErrorComplete()
                        .andThen(Completable.defer(() -> applicationModule.start(context1)))
                        .doOnError(err -> context.log()
                                .error("Error while executing start of " + appModuleName, err))
                        .onErrorComplete());
    }

    @Override
    public Completable onConfigChange(TLContext context) {
        return getContext(context)
                .flatMapCompletable(applicationModule::configChange)
                .doOnError(ex -> context.log().error("Error while executing configChange of " + appModuleName, ex))
                .onErrorComplete();
    }

    @Override
    public Completable onFinish(TLContext context) {
        return getContext(context)
                .flatMapCompletable(context1 -> Completable.fromAction(() -> applicationModule.onFinish(context1))
                        .doOnError(err -> context.log()
                                .error("Error while executing onFinish of " + appModuleName, err))
                        .onErrorComplete()
                        .andThen(Completable.defer(() -> applicationModule.finish(context1)))
                        .doOnError(err -> context.log()
                                .error("Error while executing finish of " + appModuleName, err))
                        .onErrorComplete());
    }

    @Override
    public Completable onHealthCheck(TLContext context) {
        return getContext(context).flatMapCompletable(applicationModule::healthCheck)
                .doOnError(ex -> context.log().error("Error while executing healthcheck of " + appModuleName, ex));
    }

    @Override
    public String toString() {
        return "Application Module: " + appModuleName;
    }
}
