package com.tracelink.helloworld;

import com.tracelink.sdk.SimpleHandler;
import com.tracelink.sdk.TLObject;
import com.tracelink.sdk.annotation.TLHandler;
import com.tracelink.sdk.context.TLContext;
import com.tracelink.hello.response.DeployPod;
import com.tracelink.hello.response.HelloRequest;
import com.tracelink.hello.response.HelloResponse;

@TLHandler(
    application="SHRT",
    eventName = "helloEvent",
    eventVersion = "v1",
    outputs = {"app:event:version", "app:event:version"},
    publish = {"app:event:version", "app:event:version"}
)
public class DeployPodHandler implements SimpleHandler<HelloRequest> {

    public void onStart(TLContext context) {
    }

    /**
     * Process the event.  The return value is sent as a response.
     * @param context
     * @param event
     * @return
     */
    public TLObject processEvent(TLContext context, HelloRequest event) {

        DeployPod deployPod = new DeployPod();
        deployPod.setApplicationId("myApp");
        deployPod.setModule("Hello");
        deployPod.setVersion("1");
        context.container().sendMessage("helloCalled", deployPod);
        return null;
    }

    public void onFinish(TLContext context) {
    }

}
