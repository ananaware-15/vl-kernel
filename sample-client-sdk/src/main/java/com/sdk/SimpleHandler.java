package com.sdk;

import com.sdk.context.TLContext;

public interface SimpleHandler<T extends TLObject> {


    void onStart(TLContext context);

    TLObject processEvent(TLContext context, T event );

    void onFinish(TLContext context);


}
