package com.tracelink.helloworld;

import com.sdk.ASyncHandler;
import com.sdk.TLObject;
import com.sdk.annotation.TLHandler;
import com.sdk.context.TLContext;
import com.tracelink.hello.response.HelloRequest;
import com.tracelink.hello.response.HelloResponse;
import io.reactivex.ObservableEmitter;

@TLHandler(
    application="SHRT",
    eventName = "helloEvent",
    eventVersion = "v1",
    outputs = {"app:event:version", "app:event:version"},
    publish = {"app:event:version", "app:event:version"}
)
public class ASyncHelloHandler implements ASyncHandler<HelloRequest> {

    public void onStart(TLContext context) {
    }

    public void processEvent(TLContext context, HelloRequest event, ObservableEmitter<TLObject> emiiter) {
        HelloResponse helloResponse = new HelloResponse();
        helloResponse.setMessage( "Hello:" + event.getMessage() );
        emiiter.onNext( helloResponse );
        emiiter.onComplete();
    }

    public void onFinish(TLContext context) {
    }

}
