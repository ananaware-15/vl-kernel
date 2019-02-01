package com.tracelink.helloworld;


import com.tracelink.hello.response.HelloRequest;
import com.tracelink.hello.response.HelloResponse;
import com.tracelink.sdk.ASyncHandler;
import com.tracelink.sdk.TLObject;
import com.tracelink.sdk.annotation.TLHandler;
import com.tracelink.sdk.context.TLContext;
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
