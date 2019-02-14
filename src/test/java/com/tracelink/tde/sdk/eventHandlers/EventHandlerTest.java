package com.tracelink.tde.sdk.eventHandlers;

import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import io.vertx.core.AsyncResult;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.Json;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import junit.framework.TestCase;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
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

        MultiMap headerMap = createHeader("demo:hello-request:v1");
        HelloSchema request = new HelloSchema();
        request.setMessage("UnitTest");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap);
        final String encodedRequest = Json.encode(request);

        BlockingQueue<AsyncResult<Message<Object>>> queue = new LinkedBlockingQueue<>();
        AtomicReference<Message> msg = new AtomicReference<>();
        vertx.eventBus().send("demo:hello-request:v1", encodedRequest, options, (rslt) -> {
            queue.add(rslt);
        });

        AsyncResult<Message<Object>> rslt = queue.take();
        final HelloResponseSchema helloResponseSchema = Json.decodeValue((String) rslt.result().body(), HelloResponseSchema.class);
        assertEquals("Hello: UnitTest", helloResponseSchema.getMessage());

    }

    @Test
    public void testInvalidCall_NoHandlers() throws InterruptedException, IOException, ClassNotFoundException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        BlockingQueue queue = new LinkedBlockingQueue<String>();
        MultiMap headerMap = createHeader("demo:hello-request:v1");
        HelloSchema request = new HelloSchema();
        request.setMessage("UnitTest");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap);
        final String encodedRequest = Json.encode(request);
        synchronized (asyncWait){
            vertx.eventBus().send("demo:hello-request:v2", encodedRequest, options, (rslt) -> {
                if (rslt.failed()) {
                    // logger.error("Failed:"+rslt.cause().getMessage(), rslt.cause());
                    queue.add(rslt.cause().getMessage());
                } else {
                    queue.add("");
                }
            });
        }
        var msg = queue.take();
        assertEquals("No handlers for address demo:hello-request:v2", msg);

    }

    @Test
    public void testInvalid_NPE_Handler() throws InterruptedException, IOException, ClassNotFoundException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        MultiMap headerMap = createHeader("demo:npe-request:v1");
        HelloSchema request = new HelloSchema();
        request.setMessage("UnitTest");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap);
        final String encodedRequest = Json.encode(request);
        BlockingQueue<AsyncResult<Message<Object>>> queue = new LinkedBlockingQueue<>();
        synchronized (asyncWait){
            vertx.eventBus().send("demo:npe-request:v1", encodedRequest, options, (rslt) -> {
                queue.add(rslt);

            });
        }
        /**
         * This fails unit test as message back is the string
         * TLEventProcessor can not handle the 'demo:hello-request:v2' event.
         * instead of an error
         */
        var msg = queue.take();
        assertTrue("Expected failure", msg.failed());

    }

    @Test
    public void testInvalidCall_MismatchHandler() throws InterruptedException, IOException, ClassNotFoundException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        BlockingQueue queue = new LinkedBlockingQueue<String>();

        MultiMap headerMap = createHeader("demo:hello-request:v2");
        HelloSchema request = new HelloSchema();
        request.setMessage("UnitTest");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap);

        final String encodedRequest = Json.encode(request);

        /**
         * This fails unit test as message back is the string
         * TLEventProcessor can not handle the 'demo:hello-request:v2' event.
         * instead of an error
         */
        synchronized (asyncWait){
            vertx.eventBus().send("demo:hello-request:v1", encodedRequest, options, (rslt) -> {
                if (rslt.failed()) {
                    logger.error("Failed:"+rslt.cause().getMessage(), rslt.cause());
                    queue.add(rslt.cause().getMessage());
                } else {
                    queue.add("");
                }
            });
        }
        var msg = queue.take();
        assertEquals("No handlers for address demo:hello-request:v2", msg);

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

