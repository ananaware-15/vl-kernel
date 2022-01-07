package com.tracelink.dnp.sdk.appregister.testCases.dnprx_scan;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import io.reactivex.Single;

@TLMessageHandler(
        messageType = "foo:message-type:v1",
        messageService = "foo:message-service:v1"
)
public class DeciderHandler extends TLDeciderMessageHandlerRx {

    @Override
    public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                         TLObject tlObject) {
        return null;
    }
}
