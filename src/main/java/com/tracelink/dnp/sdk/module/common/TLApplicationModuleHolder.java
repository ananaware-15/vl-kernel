package com.tracelink.dnp.sdk.module.common;

import com.tracelink.dnp.api.context.TLContext;
import io.reactivex.Completable;

import java.util.Set;

public interface TLApplicationModuleHolder {

    boolean linking();

    Set<String> linkingOff();

    Completable onStart(TLContext context);

    Completable onFinish(TLContext context);
}
