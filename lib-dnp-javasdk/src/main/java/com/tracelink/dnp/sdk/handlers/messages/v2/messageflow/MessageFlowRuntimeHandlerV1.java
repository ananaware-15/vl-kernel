package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;

import io.reactivex.Single;

/**
 * MessageFlow runtime layer
 * Created by jlamendola on 09Nov2022
 */
public class MessageFlowRuntimeHandlerV1  implements TLDeciderMessageHandlerRxV2
        <SingleMessage<? extends TLObject>> {

    @Override
    public Single<TLDeciderReturnV2> processMessage(
            DnpContextRx context, SingleMessage<? extends TLObject> message) {
        context.log().info("MESSAGE FLOW RUNTIME");
        context.log().info("Message processing ID: " + message.getMessageProcessingId());
        context.log().info("Message: " + message.getPayload().toString());
        return Single.just(new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE));
    }
}
