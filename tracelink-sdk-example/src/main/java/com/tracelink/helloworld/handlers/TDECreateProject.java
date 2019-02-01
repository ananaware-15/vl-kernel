package com.tracelink.helloworld.handlers;

import com.tracelink.schema.CreateProjectRequest;
import com.tracelink.sdk.ASyncHandler;
import com.tracelink.sdk.TLObject;
import com.tracelink.sdk.annotation.TLHandler;
import com.tracelink.sdk.context.TLContext;
import io.reactivex.Observable;
import io.reactivex.ObservableEmitter;

@TLHandler(
    application="BBEE",
    eventName = "createProject",
    eventVersion = "v1",
    outputs = {"BBEE:helloResponse:V1", "BBEE:helloError:V1"},
    publish = {"BBEE:createRepository:V2"}
)
public class TDECreateProject implements ASyncHandler<CreateProjectRequest> {

    public void onStart(TLContext context) {
    }

    /**
     * Process the event.  The return value is sent as a response.
     * @param context
     * @param event
     * @return
     */
    public void processEvent(TLContext context, CreateProjectRequest event, ObservableEmitter<TLObject> emitter) {

        final Observable<TLObject> k8Observable = context.container().sendASyncMessage("K8Factory:deploy:v1", event);
        k8Observable.subscribe( (resp) -> {
            emitter.onNext( resp);
            emitter.onComplete();
        });
    }

    public void onFinish(TLContext context) {
    }

}
