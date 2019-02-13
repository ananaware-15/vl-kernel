package com.tracelink.tde.sdk.examples;



import com.tracelink.tde.sdk.TLBaseVerticle;
import io.vertx.core.DeploymentOptions;

import java.util.Arrays;
import java.util.List;

/***
 * To run this.
 *
 * 1. Package the lib-tde-javasdk-example-eh-demo project
 *
 * Create a launcher:
 * com.tracelink.tde.sdk.TLLauncher
 * args:   run com.tracelink.tde.sdk.examples.JarBootVerticle
 * working dir: $MODULE_WORKING_DIR$
 *
 *
 */
public class JarBootVerticle extends TLBaseVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected void run() {
        System.out.println("Jar loading project");
        String cp1 = "../event-handler-demo/target/lib-tde-javasdk-example-eh-demo-1.0.0-SNAPSHOT.jar";
        List<String> extraClasspath = Arrays.asList(cp1);
        vertx.deployVerticle("java:" + "com.tracelink.tde.sdk.examples.BootVerticle", new DeploymentOptions().
                setIsolationGroup("test").
                setExtraClasspath(extraClasspath),event -> {
            System.out.println("Event:" + event);
            if ( event.failed()) {
                System.out.println("Cause: " + event.cause() );
                event.cause().printStackTrace();
            }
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
