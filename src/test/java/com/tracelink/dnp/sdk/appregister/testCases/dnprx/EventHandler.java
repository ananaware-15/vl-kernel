package com.tracelink.dnp.sdk.appregister.testCases.dnprx;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
import io.reactivex.Single;

@TLHandler(
        input = "dnp:foo-bar:v1"
)
public class EventHandler extends DnpEventHandlerRx<GenericTLObject, GenericTLObject> {

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx dnpContextRx, GenericTLObject genericTLObject) {
        return null;
    }
}
