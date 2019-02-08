package com.tracelink.tde.sdk.annotations.testCases.testRec.inner;


import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;

@com.tracelink.tde.api.annotation.TLEventHandler(
        input = "app1:testSchema:v1",
        output = "app1:testSchema-response:v1"
)
public class TestEventHandler3 extends TLEventHandler<HelloSchema, HelloResponseSchema> {

    public void preRegister(Context context) {

    }

    public HelloResponseSchema processEvent(Context context, HelloSchema inputMessage) {
        final HelloResponseSchema helloResponseSchema = new HelloResponseSchema();
        helloResponseSchema.setMessage("Hello: " + inputMessage.getMessage() );
        return helloResponseSchema;
    }

    public void preDestroy(Context context) {

    }
}
