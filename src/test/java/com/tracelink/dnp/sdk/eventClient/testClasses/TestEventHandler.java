package com.tracelink.dnp.sdk.eventClient.testClasses;


import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloSchema;

@com.tracelink.dnp.api.annotation.TLHandler(
        input = "demo:hello-request:v1",
        output = "app1:testSchema-response:v1"
)
public class TestEventHandler extends TLEventHandler<HelloSchema, HelloResponseSchema> {

    public void preRegister(Context context) {
        System.out.println("In Preregister");
    }

    public HelloResponseSchema processEvent(Context context, HelloSchema inputMessage) {
        System.out.println("Have a message");
        final HelloResponseSchema helloResponseSchema = new HelloResponseSchema();
        helloResponseSchema.setMessage("Hello: " + inputMessage.getMessage() );
        return helloResponseSchema;
    }

    public void preDestroy(Context context) {
        System.out.println("In Predestroy");
    }
}
