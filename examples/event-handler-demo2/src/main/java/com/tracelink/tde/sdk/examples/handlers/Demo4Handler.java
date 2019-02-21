package com.tracelink.tde.sdk.examples.handlers;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.examples.models.HelloResponse;

@TLHandler(
        input = "demo:hello4-request:v2",
        output = "demo:hello-response:v1"
)
public class Demo4Handler extends TLEventHandler<HelloRequest, HelloResponse> {

    public Demo4Handler() {
        System.out.println("DemoHandler4 has been created!");
    }

    @Override
    public HelloResponse processEvent(Context context, HelloRequest event) {
        System.out.println("================================");
        System.out.println("Thread: " + Thread.currentThread() );
        System.out.println("Event: " + context.eventHeaders() );
        System.out.println("DemoHandler4: An event has been received with message: " + event.getMessage());
        HelloResponse helloResponse = new HelloResponse();
        helloResponse.setMessage( "Hey this is DemoHandler4 replying to message:" + event.getMessage() );

//        System.out.println("DemoHandler4: Sleep for 5 seconds");
//        try {
//            Thread.sleep(5000);
//        } catch (InterruptedException e) {
//            e.printStackTrace();
//        }
//        System.out.println("DemoHandler4: awake");

        return helloResponse;
    }
}
