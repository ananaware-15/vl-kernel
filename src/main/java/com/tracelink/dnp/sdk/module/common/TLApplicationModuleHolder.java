package com.tracelink.dnp.sdk.module.common;

import com.tracelink.dnp.api.context.TLContext;
import io.reactivex.Completable;

public interface TLApplicationModuleHolder {

    Completable onStart(TLContext context);

    Completable onFinish(TLContext context);
}
