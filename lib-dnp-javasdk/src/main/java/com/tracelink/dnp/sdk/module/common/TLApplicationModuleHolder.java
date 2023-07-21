package com.tracelink.dnp.sdk.module.common;

import com.tracelink.dnp.api.context.TLContext;
import io.reactivex.Completable;

import java.util.Set;

public interface TLApplicationModuleHolder {

    String loggerName();

    /* -- Annotated information -- */
    Set<String> dataObjects();

    Set<String> nonPersistentObject();

    boolean linking();

    Set<String> linkingOff();

    /* -- App module methods -- */
    Completable onStart(TLContext context);

    Completable onConfigChange(TLContext context);

    Completable onHealthCheck(TLContext context);

    Completable onFinish(TLContext context);
}
