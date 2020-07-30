/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.transitions;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;

import io.reactivex.Single;

/**
 * Handles delegation of transition events triggered by state changes in worldview.
 */
@TLHandler(
        input = "common:transition:v1",
        output = "common:transition-response:v1"
)
public class CommonTransitionEventHandler extends DnpEventHandlerRx<CommonTransitionV1, CommonTransitionResponseV1> {
    @Override
    public Single<CommonTransitionResponseV1> processEvent(DnpContextRx context, CommonTransitionV1 event) {
        return null;
    }
}
