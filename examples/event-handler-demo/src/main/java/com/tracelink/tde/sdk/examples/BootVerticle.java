package com.tracelink.tde.sdk.examples;

import com.tracelink.tde.sdk.TLApplicationVerticle;
import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.tde.sdk.events.TLEventProcessor;
import com.tracelink.tde.sdk.examples.handlers.DemoHandler;
import com.tracelink.tde.sdk.examples.handlers.DemoHandlerReactive;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.examples.models.HelloResponse;
import com.tracelink.tde.sdk.exceptions.HandlerException;
import io.vertx.reactivex.core.eventbus.Message;

public class BootVerticle extends TLApplicationVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected void run() {
        System.out.println("Hello from BootVerticle");
    }

    @Override
    protected void stopDelegates() throws Exception {

    }

    @Override
    protected void initializeDelegates() {

    }

    @Override
    public void registerConsumers() {
        super.registerConsumers();
        System.out.println("Hello from registerConsumers");

        TLEventProcessor demoProcessor = new TLEventProcessor<HelloRequest, HelloResponse>
                (vertx, new DemoHandler(), "demo:hello:v1", HelloRequest.class, HelloResponse.class);

        demoProcessor.register();

    }

    @Override
    protected String getBasePackage() {
        return "com.tracelink.tde.sdk.examples";
    }


}
