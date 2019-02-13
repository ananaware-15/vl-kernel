package com.tracelink.tde.sdk.eventHandlers;

import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.tde.sdk.annotations.AnnotationProcessor;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.tde.sdk.annotations.testCases.testRec.TestEventHandler2;
import com.tracelink.tde.sdk.annotations.testCases.testRec.inner.TestEventHandler3;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.Json;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.ext.unit.Async;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import junit.framework.TestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@RunWith(VertxUnitRunner.class)
public class EventHandlerTest extends TestCase {

    private Vertx vertx;
    private Object asyncWait = new Object();
    protected final Logger logger = LoggerFactory.getLogger(EventHandlerTest.class);


    @Before
    public void setUp(TestContext context) {

        vertx = Vertx.vertx();
        DeploymentOptions options = new DeploymentOptions();
        options.setIsolationGroup("test");
        vertx.deployVerticle("com.tracelink.tde.sdk.eventHandlers.testClasses.BootVerticle", options, (r) -> {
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

        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();

        contextV1.withAuthzToken("Authz")
                .withEventId(UUID.randomUUID().toString())
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("demo:hello-request:v1")
                .withLicensePlate("XXYY")
                .withEventVersion("v1")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        HelloSchema request = new HelloSchema();
        request.setMessage("UnitTest");

        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap);

        final String encodedRequest = Json.encode(request);
        logger.info("Req:" + encodedRequest);

        AtomicReference<Message> msg = new AtomicReference<>();
        vertx.eventBus().send("demo:hello-request:v1", encodedRequest, options, (rslt) -> {
            msg.set(rslt.result());
            synchronized (asyncWait){
                asyncWait.notify();
            }
        });

        synchronized (asyncWait){
            asyncWait.wait();
        }

        var rslt = msg.get();
        logger.info("Result: " + rslt);
        final HelloResponseSchema helloResponseSchema = Json.decodeValue((String) rslt.body(), HelloResponseSchema.class);
        assertEquals("Hello: UnitTest", helloResponseSchema.getMessage());

    }

    @After
    public void tearDown(TestContext context) {
        vertx.close();
    }

}

