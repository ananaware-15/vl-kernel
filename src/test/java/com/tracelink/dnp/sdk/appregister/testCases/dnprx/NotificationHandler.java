package com.tracelink.dnp.sdk.appregister.testCases.dnprx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
import io.reactivex.Single;

@TLMessageHandler(
        messageType = "foo:message-type:v1",
        messageService = "foo:message-service:v1"
)
public class NotificationHandler extends TLNotificationMessageHandlerRx<GenericTLObject> {

    @Override
    public Single<TLNotificationMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                              GenericTLObject genericTLObject) {
        return null;
    }
}
