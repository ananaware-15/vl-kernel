package com.tracelink.sdk;

import com.tracelink.sdk.context.TLContext;

public interface SimpleHealthCheck {

    boolean checkHealth(TLContext tlContext);

}
