package com.tracelink.sdk;

import com.tracelink.sdk.context.TLContext;
import io.reactivex.ObservableEmitter;


public interface ASyncHandler<T extends TLObject> {


    void onStart(TLContext context);

    void processEvent(TLContext context, T event, ObservableEmitter<TLObject> emiiter);

    void onFinish(TLContext context);


}
