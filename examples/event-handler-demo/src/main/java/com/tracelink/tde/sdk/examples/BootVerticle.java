package com.tracelink.tde.sdk.examples;

import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.tde.sdk.events.TLEventProcessor;
import com.tracelink.tde.sdk.events.TLEventProcessorFactory;
import com.tracelink.tde.sdk.examples.handlers.DemoHandler;

public class BootVerticle extends TLBaseVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected void run() {

    }

    @Override
    protected void stopDelegates() throws Exception {

    }

    @Override
    protected void initializeDelegates() {

    }

    @Override
    public void registerConsumers() {
        TLEventProcessorFactory factory = new TLEventProcessorFactory(vertx);
        TLEventProcessor processor = new TLEventProcessor<>(vertx, new DemoHandler());
        processor.register();
        //factory.createEventProcessor(new DemoHandler()).register();
    }
}
