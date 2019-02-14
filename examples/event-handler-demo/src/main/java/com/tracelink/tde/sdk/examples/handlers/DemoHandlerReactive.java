package com.tracelink.tde.sdk.examples.handlers;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLEventHandlerReactive;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.examples.models.HelloResponse;

@TLHandler(
        input = "demo:hello-reactive-request:v1",
        output = "demo:hello-response:v1"
)
public class DemoHandlerReactive extends TLEventHandlerReactive<HelloRequest, HelloResponse> {

    @Override
    public HelloResponse processEvent(Context context, HelloRequest event) throws HttpCodedException {
        HelloResponse helloResponse = new HelloResponse();
        helloResponse.setMessage( "Hello:" + event.getMessage() );
        return helloResponse;
    }

}
