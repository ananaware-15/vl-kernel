package com.tracelink.tde.sdk.examples;

import io.vertx.core.json.Json;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

@RunWith(VertxUnitRunner.class)
public class Blah {

    private Vertx vertx;


    @Test
    public void computeSomethingByNullPlan() {

        SenderVerticle verticle = new SenderVerticle();

        verticle.run();


    }

}
