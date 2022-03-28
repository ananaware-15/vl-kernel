package com.tracelink.dnp.sdk.mpf.handlers;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.system.mpferrorpayloadv2.SystemMPFErrorPayloadV2;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.function.Consumer;


public class TLDefaultMpfErrorHandler implements TLErrorMessageHandlerRxV2<SingleMessage<SystemMPFErrorPayloadV2>> {
    @Override
    public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                    SingleMessage<SystemMPFErrorPayloadV2> message) {
        //return Single.error(new MPFException(Maps.newHashMap(), 500));
        MessageRetrialConfiguration retrialConfiguration = message.getPayloadWrapper().getRetryConfiguration();
        if (message.getPayload().getData().getCurrentRetryCount() < retrialConfiguration.getMaxRetryCount()) {
            TLDeciderReturnV2 resp = new TLDeciderReturnV2()
                    .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                    .withContextVariables(message.getContextVariables());
            long waitIntervalSecs = retrialConfiguration.getParkBackOffInSeconds() * 2
                    * message.getPayload().getData().getCurrentRetryCount();
            dnpContextRx.log().info("Default Error Message Handler Invoked by messageType: {} and "
                    + "messageService: {} This is retry attempt {} of max {} with wait interval of {} seconds and processId: {}",
                    message.getPayload().getData().getInitiatingMessageType(),
                    message.getPayload().getData().getInitiatingMessageService(),
                    message.getPayload().getData().getCurrentRetryCount(),
                    retrialConfiguration.getMaxRetryCount(),
                    waitIntervalSecs, message.getMessageProcessingId());
            TLRequestMessageV2 req = new TLRequestMessageV2()
                    .withStepName(message.getPayload().getData().getInitiatingStepName())
                    //.withTimeout(waitIntervalSecs)
                    .withMessageService(message.getPayload().getData().getInitiatingMessageService());
            req.withPayload(new Json().decodeValueRelaxed(message.getPayload().getData().getInitiatingPayload(),
                                    GenericTLObject.class)
                            .orElseThrow(err -> new RuntimeException("Error decoding message payload", err)))
                    .withMessageType(message.getPayload().getData().getInitiatingMessageType());
            resp.withRequest(req)
                    .withPauseDuration(waitIntervalSecs)
                    .withPauseResponse(true);
//            return dnpContextRx.timer().timer()
            return Single.just(resp);
        } else {
            dnpContextRx.log().error("Default Error Message Handler. Retry count has exceeded "
                    + "maxRetryCont");
            return Single.error(new MPFException(Maps.newHashMap(), 500));
        }
    }
}
