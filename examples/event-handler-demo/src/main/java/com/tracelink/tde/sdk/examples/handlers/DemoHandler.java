package com.tracelink.tde.sdk.examples.handlers;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.examples.models.HelloResponse;

@TLHandler(
        input = "demo:hello-request:v1",
        output = "demo:hello-response:v1"
)
public class DemoHandler extends TLEventHandler<HelloRequest, HelloResponse> {

    public DemoHandler() {
        System.out.println("DemoHandler has been created!");
    }

    @Override
    public HelloResponse processEvent(Context context, HelloRequest event) throws HttpCodedException {
        System.out.println("An event has been received with message: " + event.getMessage());
        HelloResponse helloResponse = new HelloResponse();
        helloResponse.setMessage( "Hello:" + event.getMessage() );

        final HelloResponse resp2 = context.client().events().send("demo:hello-request:v2", context, event, HelloResponse.class);
        helloResponse.setMessage( "Hello:" + event.getMessage() + " : " + resp2.getMessage() );

        return helloResponse;
    }

}
