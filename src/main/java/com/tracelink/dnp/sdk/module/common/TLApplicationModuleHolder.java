package com.tracelink.dnp.sdk.module.common;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.models.ProxyEvent;
import io.reactivex.Completable;

import java.util.Set;

public interface TLApplicationModuleHolder {

    /* -- Annotated information -- */
    Set<String> dataObjects();

    Set<String> nonPersistentObject();

    Set<ProxyEvent> proxyEvents();

    boolean linking();

    Set<String> linkingOff();

    /* -- App module methods -- */
    Completable onStart(TLContext context);

    Completable onFinish(TLContext context);
}
