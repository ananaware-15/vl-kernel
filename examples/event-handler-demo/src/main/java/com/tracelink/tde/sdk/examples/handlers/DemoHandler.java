package com.tracelink.tde.sdk.examples.handlers;

import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.examples.models.HelloResponse;
import io.reactivex.Single;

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
        System.out.println("DemoHandler: An event has been received with message: " + event.getMessage());
        HelloResponse helloResponse = new HelloResponse();
        helloResponse.setMessage( "Hello:" + event.getMessage() );

        String nextEvent = "demo:hello-request:v2";
        System.out.println("DemoHandler: Sending to: " + nextEvent);
        final HelloResponse resp2 = context.client().events().send(nextEvent, context, event, HelloResponse.class);
        helloResponse.setMessage( "Hello:" + event.getMessage() + " : " + resp2.getMessage() );
//        final Single<HelloResponse> resp2 = context.client().events().sendRx(nextEvent, context, event, HelloResponse.class);
//        resp2.subscribe((rslt)->{
//            System.out.println("Ok: " + rslt.getMessage() );
//        }, Throwable::printStackTrace
//        );

        return helloResponse;
    }

}
