package com.tracelink.dnp.sdk.appregister.testCases.legacy;

import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
import io.reactivex.Single;

@TLHandler(
        input = "rx:foo-bar:v1"
)
public class EventHandlerRx extends TLEventHandlerReactive<GenericTLObject, GenericTLObject> {

    @Override
    public Single<GenericTLObject> processEvent(Context context, GenericTLObject genericTLObject) {
        return null;
    }
}
