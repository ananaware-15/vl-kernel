package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MPFMessage;
import com.tracelink.dnp.api.models.TLJsonObject;

/**
 * This class lives in SDK, applications should not create their own instance of transaction workflow handlers.
 * Their transaction-related handlers should be deciders or activities that get delegated to by the SDK runtime.
 * Created by jlamendola on 09Feb2023
 */
public interface TLTransactionWorkflowRuntimeHandlerRx<W extends MPFMessage<TLJsonObject>>
        extends TLDeciderMessageHandlerRxV2<W> {
}
