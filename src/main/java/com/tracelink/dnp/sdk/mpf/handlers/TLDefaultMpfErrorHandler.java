package com.tracelink.dnp.sdk.mpf.handlers;

import com.tracelink.dnp.api.annotation.TLMPFDeciderErrorHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.CompositeMessage;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.pojos.system.mpferrorpayloadv2.SystemMPFErrorPayloadV2;
import io.reactivex.Single;

@TLMPFDeciderErrorHandler(
        messageService = "*"
)
public class TLDefaultMpfErrorHandler implements TLErrorMessageHandlerRxV2<CompositeMessage> {
    @Override
    public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                    CompositeMessage message) {
        return null;
    }
}
