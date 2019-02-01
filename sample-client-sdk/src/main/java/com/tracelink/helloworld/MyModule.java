package com.tracelink.helloworld;

import com.sdk.Module;
import com.sdk.context.TLContext;
import com.sdk.annotation.TLModule;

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
