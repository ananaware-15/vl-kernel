package com.tracelink.dnp.sdk.appregister.testCases.dnp;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
import com.tracelink.dnp.utils.functional.Try;

@TLHandler(
        input = "dnp:foo-bar:v1"
)
public class EventHandler extends DnpEventHandler<GenericTLObject, GenericTLObject> {

    @Override
    public Try<GenericTLObject> processEvent(DnpContext context, GenericTLObject genericTLObject) {
        return Try.ofNullable(genericTLObject);
    }
}
