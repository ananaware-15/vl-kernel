package com.tracelink.tde.sdk.examples;



import com.tracelink.tde.sdk.TLApplicationVerticle;
import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.tde.sdk.events.TLEventProcessor;
import com.tracelink.tde.sdk.examples.handlers.DemoHandler;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.examples.models.HelloResponse;
import io.vertx.core.DeploymentOptions;

import java.util.Arrays;
import java.util.List;

public class JarBootVerticle extends TLBaseVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected void run() {
        System.out.println("Jar loading");
        String cp1 = "/Users/slotti/tiger/work/tde-lib-javasdk/target/lib-tde-javasdk-1.0.0-SNAPSHOT.jar";
        List<String> extraClasspath = Arrays.asList(cp1);
        vertx.deployVerticle("java:" + "com.tracelink.tde.sdk.examples.BootVerticle", new DeploymentOptions().
                setExtraClasspath(extraClasspath),event -> {
            System.out.println("Event:" + event);
        });
    }

    @Override
    protected void stopDelegates() throws Exception {

    }

    @Override
    protected void initializeDelegates() {

    }

    @Override
    public void registerConsumers() {
    }

}
