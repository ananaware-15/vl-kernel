package com.tracelink.helloworld.healthChecks;

import com.tracelink.sdk.SimpleHealthCheck;
import com.tracelink.sdk.context.TLContext;
import com.tracelink.sdk.annotation.TLHealthCheck;

@TLHealthCheck(
        checkName = "externalPaymentSystem"
)
public class MyHealthCheck implements SimpleHealthCheck {


    public boolean checkHealth(TLContext tlContext) {

        /// Call ecternal .. to verify

        return true;
    }

}
