package com.tracelink.helloworld.handlers;


import com.tracelink.schema.HelloRequest;
import com.tracelink.schema.HelloResponse;
import com.tracelink.sdk.ASyncHandler;
import com.tracelink.sdk.TLObject;
import com.tracelink.sdk.annotation.TLHandler;
import com.tracelink.sdk.context.TLContext;
import io.reactivex.ObservableEmitter;

@TLHandler(
    application="SHRT",
    eventName = "helloEvent",
    eventVersion = "v1",
    outputs = {"SHRT:helloResponse:V1"}
)
public class ASyncHelloHandler implements ASyncHandler<HelloRequest> {

    public void onStart(TLContext context) {
    }

    /***
     * This is an async handler but it running as sync.
     * @param context
     * @param event
     * @param emitter
     */
    public void processEvent(TLContext context, HelloRequest event, ObservableEmitter<TLObject> emitter) {
        HelloResponse helloResponse = new HelloResponse();
        helloResponse.setMessage( "Hello:" + event.getMessage() );
        emitter.onNext( helloResponse );
        emitter.onComplete();
    }

    public void onFinish(TLContext context) {
    }

}
