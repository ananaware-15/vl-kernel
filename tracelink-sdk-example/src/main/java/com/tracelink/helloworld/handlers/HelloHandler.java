package com.tracelink.helloworld.handlers;

import com.tracelink.sdk.SimpleHandler;
import com.tracelink.sdk.TLObject;
import com.tracelink.sdk.annotation.TLHandler;
import com.tracelink.sdk.context.TLContext;
import com.tracelink.schema.HelloRequest;
import com.tracelink.schema.HelloResponse;

@TLHandler(
    application="SHRT",
    eventName = "helloEvent",
    eventVersion = "v1",
    outputs = {"BBEE:helloResponse:V1", "BBEE:helloError:V1"}

)
public class HelloHandler implements SimpleHandler<HelloRequest> {

    public void onStart(TLContext context) {
    }


    /**
     * Process the event.  The return value is sent as a response.
     * @param context
     * @param event
     * @return
     */
    public TLObject processEvent(TLContext context, HelloRequest event) {

        HelloResponse helloResponse = new HelloResponse();
        helloResponse.setMessage( "Hello:" + event.getMessage() );
        return helloResponse;
    }


    public void onFinish(TLContext context) {

    }

}
