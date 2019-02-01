package com.tracelink.helloworld;

import com.sdk.ASyncHandler;
import com.sdk.TLObject;
import com.sdk.annotation.TLHandler;
import com.sdk.context.TLContext;
import com.tracelink.hello.response.HelloRequest;
import com.tracelink.hello.response.HelloResponse;
import io.reactivex.Observable;
import io.reactivex.ObservableEmitter;
import io.reactivex.ObservableOnSubscribe;

@TLHandler(
    application="SHRT",
    eventName = "helloEvent",
    eventVersion = "v1",
    outputs = {"app:event:version", "app:event:version"},
    publish = {"app:event:version", "app:event:version"}
)
public class TDECreateProject implements ASyncHandler<HelloRequest> {

    public void onStart(TLContext context) {
    }

    /**
     * Process the event.  The return value is sent as a response.
     * @param context
     * @param event
     * @return
     */
    public void processEvent(TLContext context, HelloRequest event, ObservableEmitter<TLObject> emiiter) {

        final Observable<TLObject> k8Observable = context.container().sendASyncMessage("K8Factory:deploy:v1", event);
        k8Observable.subscribe( (resp) -> {
            emiiter.onNext( resp);
            emiiter.onComplete();
        });
    }

    public void onFinish(TLContext context) {
    }

}
