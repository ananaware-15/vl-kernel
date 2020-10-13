package com.tracelink.dnp.sdk.appregister.testCases.dnp;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.sdk.handlers.events.js.JsTLObject;
import com.tracelink.dnp.utils.functional.Try;

@TLHandler(
        input = "dnp:foo-bar:v1"
)
public class EventHandler extends DnpEventHandler<JsTLObject, JsTLObject> {

    @Override
    public Try<JsTLObject> processEvent(DnpContext context, JsTLObject jsTLObject) {
        return Try.ofNullable(jsTLObject);
    }
}
