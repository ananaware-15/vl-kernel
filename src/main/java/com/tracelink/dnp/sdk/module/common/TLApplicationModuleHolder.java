package com.tracelink.dnp.sdk.module.common;

import com.tracelink.dnp.api.context.TLContext;
import io.reactivex.Completable;

import java.util.Set;

public interface TLApplicationModuleHolder {

    /* -- Annotated information -- */
    Set<String> dataObjects();

    Set<String> nonPersistentObject();

    boolean linking();

    Set<String> linkingOff();

    /* -- App module methods -- */
    Completable onStart(TLContext context);

    Completable onConfigChange(TLContext context);

    default Completable onHealthCheck(TLContext context) {
        // NOTE: each moduleHolder must override this method and call the Module.healthCheck() method.
        return Completable.complete();
    }

    Completable onFinish(TLContext context);
}
