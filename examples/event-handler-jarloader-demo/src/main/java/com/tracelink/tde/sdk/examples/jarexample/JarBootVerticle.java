package com.tracelink.tde.sdk.examples.jarexample;


import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.sdk.utils.ResourceUtils;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Future;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

/***
 * To run this.
 *
 * 1. Package the lib-tde-javasdk-example-eh-demo project
 *
 * Create a launcher:
 * com.tracelink.tde.sdk.TLLauncher
 * args:   run com.tracelink.tde.sdk.examples.jarexample.JarBootVerticle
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

        final Try<Path> paths = ResourceUtils.expandJarToTempDirectory(cp1);
        if (paths.isFailure()) {
            paths.getCause().printStackTrace();
            return;
        }

        final Try<String> templateJavaName = ResourceUtils.createTemplateVerticle(paths.get());
        if (templateJavaName.isFailure()) {
            throw new IllegalStateException("Error creating temp boot file: " + templateJavaName.getCause().getMessage(),templateJavaName.getCause());
        }

        JsonObject deployConfig = new JsonObject().put("jar", cp1).put("deployedAt", paths.get().toString());

        List<String> extraClasspath = Arrays.asList(paths.get().toString());

        vertx.deployVerticle("java:" + templateJavaName.get(), new DeploymentOptions().
                setIsolationGroup("test").
                setConfig( deployConfig ).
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
    public void registerConsumers(Future<Object> future) {
    }



}
