package com.tracelink.tde.sdk.examples.handlers;

import com.google.common.reflect.TypeToken;
import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.examples.models.HelloResponse;

@TLHandler(
        input = "demo:hello-request:v1",
        output = "demo:hello-response:v1"
)
public class DemoHandler extends TLEventHandler<HelloRequest, HelloResponse> {

    @Override
    public HelloResponse processEvent(Context context, HelloRequest event) {

        HelloResponse helloResponse = new HelloResponse();
        helloResponse.setMessage( "Hello:" + event.getMessage() );
        return helloResponse;
    }

}
