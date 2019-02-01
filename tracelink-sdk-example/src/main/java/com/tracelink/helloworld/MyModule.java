package com.tracelink.helloworld;

import com.tracelink.sdk.Module;
import com.tracelink.sdk.context.TLContext;
import com.tracelink.sdk.annotation.TLModule;

@TLModule(
        application="Hello",
        version="1.0.0"
)
public class MyModule implements Module {

    public void onStart(TLContext context) {

    }

    public void onFinish(TLContext context) {

    }
}
