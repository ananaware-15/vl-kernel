package com.tracelink.tde.sdk.examples.handlers;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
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
    public HelloResponse processEvent(Context context, HelloRequest event) throws HttpCodedException {
        System.out.println("DemoHandler2: An event has been received with message: " + event.getMessage());

        HelloRequest requestTo3 = new HelloRequest();
        requestTo3.setMessage("Hi Im from DemoHandler2");

        String nextEvent = "demo:hello-request:v3";
        System.out.println("DemoHandler2: Sending to: " + nextEvent);
        final HelloResponse resp2 = context.client().events().send(nextEvent, context, requestTo3, HelloResponse.class);


//        System.out.println("DemoHandler2: Sleep for 2 seconds");
//        try {
//            Thread.sleep(2000);
//        } catch (InterruptedException e) {
//            e.printStackTrace();
//        }
//        System.out.println("DemoHandler2: awake");

        HelloResponse helloResponse = new HelloResponse();
        helloResponse.setMessage( "Hello:" + event.getMessage() + " : " + resp2.getMessage() );
        return helloResponse;
    }

}
