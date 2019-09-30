package com.tracelink.dnp.sdk.eventHandlers.testClasses;


import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloSchema;

@com.tracelink.dnp.api.annotation.TLHandler(
        input = "demo:npe-request:v1",
        output = "app1:testSchema-response:v1"
)
public class NPEEventHandler extends TLEventHandler<HelloSchema, HelloResponseSchema> {

    public void preRegister(Context context) {

    }

    public HelloResponseSchema processEvent(Context context, HelloSchema inputMessage) {
        if (1==1) {
            throw new NullPointerException("A null pointer exception.");
        }
        System.out.println("Have a message");
        final HelloResponseSchema helloResponseSchema = new HelloResponseSchema();
        helloResponseSchema.setMessage("Hello: " + inputMessage.getMessage() );
        return helloResponseSchema;
    }

    public void preDestroy(Context context) {
    }
}
