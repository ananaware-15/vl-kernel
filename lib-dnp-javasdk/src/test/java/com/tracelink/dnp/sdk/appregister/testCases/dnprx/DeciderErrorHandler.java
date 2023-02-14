package com.tracelink.dnp.sdk.appregister.testCases.dnprx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMPFDeciderErrorHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MPFMessage;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.TestMpfMessageV2;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;

@TLMPFDeciderErrorHandler(
        messageService = "foo:message-service:v1"
)
public class DeciderErrorHandler implements TLErrorMessageHandlerRxV2<SingleMessage<TestMpfMessageV2>> {

    @Override
    public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx, SingleMessage<TestMpfMessageV2> message) {
        return null;
    }

    @Override
    public void preCommitHook(List<Pair<String, String>> list) {

    }
}
