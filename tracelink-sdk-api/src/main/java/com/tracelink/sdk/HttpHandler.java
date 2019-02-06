package com.tracelink.sdk;

import com.tracelink.sdk.context.TLContext;

public interface HttpHandler<T extends TLObject> {


    void onStart(TLContext context);

    TLObject processEvent(TLContext context, T event);

    void onFinish(TLContext context);


}
