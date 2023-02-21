package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MPFMessage;

/**
 * This class lives in SDK, applications should not create their own instance of message flow handlers.
 * Their messageFlow-related handlers should be deciders or activities that get delegated to by the SDK runtime.
 * Created by jlamendola on 09Feb2023
 */
public interface TLMessageFlowRuntimeHandlerRx<W extends MPFMessage<? extends TLObject>>
        extends TLDeciderMessageHandlerRxV2<W> {
}
