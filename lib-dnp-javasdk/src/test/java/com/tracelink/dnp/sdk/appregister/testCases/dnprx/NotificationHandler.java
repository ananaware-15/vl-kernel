package com.tracelink.dnp.sdk.appregister.testCases.dnprx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLNotificationMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLNotificationReturnV2;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import io.reactivex.Single;

@TLMessageHandler(
        messageType = "foo:message-type:v1",
        messageService = "foo:message-service:v1"
)
public class NotificationHandler implements TLNotificationMessageHandlerRxV2<GenericTLObject> {

    @Override
    public Single<TLNotificationReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                         SingleMessage<GenericTLObject> genericTLObjectSingleMessage) {
        return null;
    }
}
