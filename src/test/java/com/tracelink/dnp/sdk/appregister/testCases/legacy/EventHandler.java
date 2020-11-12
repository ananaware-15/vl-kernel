package com.tracelink.dnp.sdk.appregister.testCases.legacy;

import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;

@TLHandler(
        input = "nonrx:foo-bar:v1"
)
public class EventHandler extends TLEventHandler<GenericTLObject, GenericTLObject> {

    @Override
    public GenericTLObject processEvent(Context context, GenericTLObject genericTLObject) throws HttpCodedException {
        return null;
    }
}
