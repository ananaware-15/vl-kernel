package com.sdk;

import com.sdk.context.TLContext;
import com.tracelink.hello.response.HelloRequest;
import io.reactivex.Observable;
import io.reactivex.ObservableEmitter;
import io.reactivex.Single;


public interface ASyncHandler<T extends TLObject> {


    void onStart(TLContext context);

    void processEvent(TLContext context, HelloRequest event, ObservableEmitter<TLObject> emiiter);

    void onFinish(TLContext context);


}
