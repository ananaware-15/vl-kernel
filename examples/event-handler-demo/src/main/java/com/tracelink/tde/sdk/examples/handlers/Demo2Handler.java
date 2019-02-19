package com.tracelink.tde.sdk.examples.handlers;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.examples.models.HelloResponse;

@TLHandler(
        input = "demo:hello-request:v2",
        output = "demo:hello-response:v1"
)
public class Demo2Handler extends TLEventHandler<HelloRequest, HelloResponse> {

    public Demo2Handler() {
        System.out.println("DemoHandler2 has been created!");
    }

    @Override
    public HelloResponse processEvent(Context context, HelloRequest event) {
        System.out.println("DemoHandler2: An event has been received with message: " + event.getMessage());
        HelloResponse helloResponse = new HelloResponse();
        helloResponse.setMessage( "DemoHandler2: Hello2:" + event.getMessage() );

        return helloResponse;
    }

}
