package com.tracelink.tde.sdk.eventHandlers;

import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import io.vertx.core.AsyncResult;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import junit.framework.TestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.net.URL;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@RunWith(VertxUnitRunner.class)
public class EventHandlerJarTest extends TestCase {

    private Vertx vertx;
    private Object asyncWait = new Object();
    protected final Logger logger = LoggerFactory.getLogger(EventHandlerJarTest.class);


    @Before
    public void setUp(TestContext context) {
        String cp1 = "jars/test_handler.jar";
        final URL resource = getClass().getClassLoader().getResource(cp1);
        System.out.println("R:" + resource);


        List<String> extraClasspath = Arrays.asList(resource.getPath());


        vertx = Vertx.vertx();
        DeploymentOptions options = new DeploymentOptions();
        options.setIsolationGroup("test");
        options.setExtraClasspath(extraClasspath);

        logger.info("Loading verticle from jar: " + extraClasspath);
        vertx.deployVerticle("java:" + "com.tracelink.tde.sdk.examples.BootVerticle", options, (event) -> {
            System.out.println("Event:" + event);
            if ( event.failed()) {
                System.out.println("Cause: " + event.cause() );
                event.cause().printStackTrace();
            }
            synchronized (asyncWait){
                asyncWait.notify();
            }
        });
    }

    @Test
    public void testHello() throws InterruptedException, IOException, ClassNotFoundException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        MultiMap headerMap = createHeader("demo:hello-request:v1");
        HelloSchema request = new HelloSchema();
        request.setMessage("UnitTest");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());
        final String encodedRequest = Json.encode(request);

        vertx.eventBus().rxSend("demo:hello-request:v1", encodedRequest, options)
            .doOnSuccess( rslt -> logger.info("Response: " + rslt.body()) )
            .test()
            .awaitDone( 5, TimeUnit.SECONDS )
            .assertComplete()
            .assertNoTimeout()
            .assertNoErrors();

    }


    private MultiMap createHeader(String s) {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();

        contextV1.withAuthzToken("Authz")
                .withEventId(UUID.randomUUID().toString())
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName(s)
                .withLicensePlate("XXYY")
                .withEventVersion("v1")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        return headerMap;
    }

    @After
    public void tearDown(TestContext context) {
        vertx.close();
    }

}

