package com.tracelink.dnp.sdk.annotations.testCases.testRec.inner;


import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloSchema;

@com.tracelink.dnp.api.annotation.TLHandler(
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
