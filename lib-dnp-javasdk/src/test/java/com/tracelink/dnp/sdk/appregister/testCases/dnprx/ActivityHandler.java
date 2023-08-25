package com.tracelink.dnp.sdk.appregister.testCases.dnprx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLActivityMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import io.reactivex.Single;

@TLMessageHandler(
        messageType = "foo:message-type:v1",
        messageService = "foo:message-service:v1"
)
public class ActivityHandler implements TLActivityMessageHandlerRxV2<GenericTLObject> {

    @Override
    public Single<TLActivityReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                     SingleMessage<GenericTLObject> genericTLObjectSingleMessage) {
        return null;
    }
}
