package com.tracelink.tde.sdk.examples.handlers;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.examples.models.HelloResponse;

@TLHandler(
        input = "demo:hello-request:v1",
        output = "demo:hello-response:v1"
)
public class DemoHandler extends TLEventHandler<HelloRequest, HelloResponse> {

    @Override
    public HelloResponse processEvent(Context context, HelloRequest event) throws HttpCodedException {

        throw new HttpCodedException(HandlerErrorCode._400_BAD_REQUEST, new IllegalArgumentException("Bad Name Non Reactive"));
//        HelloResponse helloResponse = new HelloResponse();
//        helloResponse.setMessage( "Hello:" + event.getMessage() );
//        return helloResponse;
    }

}
