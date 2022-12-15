package com.tracelink.dnp.sdk.appregister.testCases.dnprx_scan;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLTransitionEventHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.transitions.TLTransition;
import io.reactivex.Single;

@TLTransitionEventHandler(fromState = "foo", toState = "bar", objectType = "foo:bar:v1")
public class TransitionHandler implements TLTransition {

    @Override
    public Single<Boolean> triggerTransition(DnpContextRx dnpContextRx, TLObject tlObject) {
        return null;
    }
}
