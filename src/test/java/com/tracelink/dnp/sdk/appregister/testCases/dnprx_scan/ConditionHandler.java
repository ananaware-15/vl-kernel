package com.tracelink.dnp.sdk.appregister.testCases.dnprx_scan;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.conditions.TLCondition;
import io.reactivex.Single;

@TLConditionHandler(fromState = "foo", toState = "bar", objectType = "foo:bar:v1")
public class ConditionHandler implements TLCondition {

    @Override
    public Single<Boolean> evaluateCondition(DnpContextRx dnpContextRx, TLObject tlObject) {
        return null;
    }
}
