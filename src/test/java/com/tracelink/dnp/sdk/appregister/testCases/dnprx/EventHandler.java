package com.tracelink.dnp.sdk.appregister.testCases.dnprx;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.js.JsTLObject;
import io.reactivex.Single;

@TLHandler(
        input = "dnp:foo-bar:v1"
)
public class EventHandler extends DnpEventHandlerRx<JsTLObject, JsTLObject> {

    @Override
    public Single<JsTLObject> processEvent(DnpContextRx dnpContextRx, JsTLObject jsTLObject) {
        return null;
    }
}
