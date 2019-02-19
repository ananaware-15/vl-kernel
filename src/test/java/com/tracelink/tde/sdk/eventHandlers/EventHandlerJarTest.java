package com.tracelink.tde.sdk.eventHandlers;

import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.tde.sdk.functional.Try;
import com.tracelink.tde.sdk.utils.ResourceUtils;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.VertxOptions;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import junit.framework.TestCase;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@RunWith(VertxUnitRunner.class)
public class EventHandlerJarTest extends TestCase {

    private Vertx vertx;
    private Object asyncWait = new Object();
    protected final Logger logger = LoggerFactory.getLogger(EventHandlerJarTest.class);

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", EventHandlerJarTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", EventHandlerJarTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void setUp(TestContext context) {

        String cp1 = "jars/test_handler.jar";
        final URL resource = getClass().getClassLoader().getResource(cp1);

        final Try<Path> paths = ResourceUtils.expandJarToTempDirectory(resource.getPath());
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


        VertxOptions vertxOptions = new VertxOptions().
                setWorkerPoolSize(5).
                setEventLoopPoolSize(10);

        vertx = Vertx.vertx(vertxOptions);
        DeploymentOptions options = new DeploymentOptions();
        options.setIsolationGroup("test");
        options.setExtraClasspath(extraClasspath);
        options.setConfig(deployConfig);
        options.setWorker(true);
        options.setWorkerPoolSize(10);

        logger.info("Loading verticle from jar: " + extraClasspath);
        vertx.deployVerticle("java:" + templateJavaName.get(), options, (event) -> {
            System.out.println("Event response:" + event);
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
            .awaitDone( 5, TimeUnit.MINUTES )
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

