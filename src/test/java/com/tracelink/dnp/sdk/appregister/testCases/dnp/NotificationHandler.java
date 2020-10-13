package com.tracelink.dnp.sdk.appregister.testCases.dnp;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.sdk.handlers.events.js.JsTLObject;

@TLMessageHandler(
        messageType = "foo:message-type:v1",
        messageService = "foo:message-service:v1"
)
public class NotificationHandler extends TLNotificationMessageHandler<JsTLObject> {

    @Override
    public TLNotificationMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext,
                                                      JsTLObject jsTLObject) {
        return null;
    }
}
