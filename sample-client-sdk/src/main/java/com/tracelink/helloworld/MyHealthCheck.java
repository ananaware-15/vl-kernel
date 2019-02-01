package com.tracelink.helloworld;

import com.sdk.SimpleHealthCheck;
import com.sdk.context.TLContext;
import com.sdk.annotation.TLHealthCheck;

@TLHealthCheck(
        checkName = "externalPaymentSystem"
)
public class MyHealthCheck implements SimpleHealthCheck {


    public boolean checkHealth(TLContext tlContext) {

        /// Call ecternal .. to verify

        return true;
    }

}
