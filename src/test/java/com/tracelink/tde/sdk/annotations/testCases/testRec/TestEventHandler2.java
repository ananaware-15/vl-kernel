package com.tracelink.tde.sdk.annotations.testCases.testRec;


import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;

@com.tracelink.tde.api.annotation.TLEventHandler(
        input = "app1:testSchemaTestEventHandler2:v1",
        output = "app1:testSchema-responseTestEventHandler2:v1"
)
public class TestEventHandler2 extends TLEventHandler<HelloSchema, HelloResponseSchema> {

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
