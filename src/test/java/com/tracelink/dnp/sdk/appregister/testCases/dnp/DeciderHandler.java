package com.tracelink.dnp.sdk.appregister.testCases.dnp;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;

@TLMessageHandler(
        messageType = "foo:message-type:v1",
        messageService = "foo:message-service:v1"
)
public class DeciderHandler extends TLDeciderMessageHandler {

    @Override
    public TLDeciderMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, TLObject tlObject) {
        return null;
    }
}
