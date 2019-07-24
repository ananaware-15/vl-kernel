package com.tracelink.tde.sdk.eventHandlers;

import com.tracelink.tde.api.context.PrefixLookupManager;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.pojos.headers.internalresponseheaderv1.HeadersInternalResponseHeaderV1;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.tde.sdk.context.ModuleContext;
import com.tracelink.tde.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.tde.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.tde.sdk.prefixlookup.PrefixLookupRegistry;
import io.reactivex.observers.TestObserver;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import junit.framework.TestCase;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@RunWith(VertxUnitRunner.class)
public class EventHandlerTest extends TestCase {

    private Vertx vertx;
    private Object asyncWait = new Object();
    private ModuleContext moduleContext;
    protected final Logger logger = LoggerFactory.getLogger(EventHandlerTest.class);

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", EventHandlerTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", EventHandlerTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void setUp(TestContext context) {

        vertx = Vertx.vertx();
        WorldviewClientsCache.getInstance().init(vertx);
        ModuleContext.ModuleContextBuilder moduleContextBuilder
                = new ModuleContext.ModuleContextBuilder(
                "dep1",
                "tracelink",
                "module-unit-test",
                "build1",
                "app1",
                null,
                null);

        moduleContext = moduleContextBuilder.build();

        JsonObject deployConfig = new JsonObject()
                .put("deploymentName", moduleContext.getDeploymentName())
                .put("provider", moduleContext.getProvider())
                .put("moduleName", moduleContext.getModuleName())
                .put("buildName", moduleContext.getBuildName())
                .put("appName", moduleContext.getAppName())
                .put("jar", moduleContext.getJar())
                .put("deployedAt", moduleContext.getDeployedAt());

        DeploymentOptions options = new DeploymentOptions();
        options.setConfig(deployConfig);

        PrefixLookupManager prefixLookupManager = Mockito.mock(PrefixLookupManagerVertex.class);
        PrefixLookupRegistry.setPrefixLookupManager(prefixLookupManager);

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

        String addressFQN = moduleContext.getPrefix() + "demo:hello-request:v1";
        MultiMap headerMap = createHeader("demo:hello-request:v1");
        HelloSchema request = new HelloSchema();
        request.setMessage("UnitTest");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());
        final String encodedRequest = Json.encode(request);
        vertx.eventBus().rxSend(addressFQN, encodedRequest, options )
                .doOnSuccess(rslt-> {
                    final HelloResponseSchema helloResponseSchema = Json.decodeValue((String) rslt.body(), HelloResponseSchema.class);
                    assertEquals("Hello: UnitTest", helloResponseSchema.getMessage());
                })
                .test()
                .awaitDone( 5, TimeUnit.SECONDS )
                .assertNoErrors()
                .assertNoTimeout()
                .assertComplete();

    }

    @Test
    public void testInvalidCall_NoHandlers() throws InterruptedException, IOException, ClassNotFoundException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        String addressFQN = moduleContext.getPrefix() + "demo:hello-request:v2";
        MultiMap headerMap = createHeader("demo:hello-request:v2");
        HelloSchema request = new HelloSchema();
        request.setMessage("UnitTest");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());
        final String encodedRequest = Json.encode(request);
        vertx.eventBus().rxSend(addressFQN, encodedRequest, options)
            .doOnError(msg -> assertEquals("No handlers for address demo:hello-request:v2",msg))
            .test()
            .awaitDone( 5, TimeUnit.SECONDS );

    }

    @Test
    public void testInvalid_NPE_Handler() throws InterruptedException, IOException, ClassNotFoundException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        String addressFQN = moduleContext.getPrefix() + "demo:npe-request:v1";
        MultiMap headerMap = createHeader("demo:npe-request:v1");
        HelloSchema request = new HelloSchema();
        request.setMessage("UnitTest");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());
        final String encodedRequest = Json.encode(request);
        vertx.eventBus().rxSend(addressFQN, encodedRequest, options)
            .doOnSuccess(msg -> {
                HeadersInternalResponseHeaderV1 headers = Json.decodeValue( msg.getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV1.class);
                assertTrue(headers.getIsErr());
                assertEquals("500_INTERNAL_SERVER_ERROR", headers.getErrCode() );
                assertEquals("A null pointer exception.", headers.getErrMsg() );
            })
            .test()
            .awaitDone( 5, TimeUnit.SECONDS )
            // .assertComplete()
            .assertNoTimeout()
            .assertNoErrors();
    }

    @Test
    public void testInvalid_TopicMismatch_Handler() throws InterruptedException, IOException, ClassNotFoundException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        String addressFQN = moduleContext.getPrefix() + "demo:npe-request:v1";
        MultiMap headerMap = createHeader("demo:npe-request:v2");
        HelloSchema request = new HelloSchema();
        request.setMessage("UnitTest");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());
        final String encodedRequest = Json.encode(request);
        TestObserver<Message<Object>> headerJson = vertx.eventBus().rxSend(addressFQN, encodedRequest, options)
                .doOnSuccess(msg -> {
                    HeadersInternalResponseHeaderV1 headers = Json.decodeValue(msg.getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV1.class);
                    assertTrue(headers.getIsErr());
                    assertEquals("400_BAD_REQUEST1", headers.getErrCode());
                    assertEquals("TLEventProcessor can not handle the 'demo:npe-request:v1.0' event.", headers.getErrMsg());
                })
                .test()
                .awaitDone(2, TimeUnit.SECONDS)
                //.assertComplete()
//                .assertNoTimeout()
                .assertNoErrors();


    }

    private MultiMap createHeader(String s) {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();

        contextV1.withAuthzToken("Authz")
                .withEventId(UUID.randomUUID().toString())
                .withOwnerId(UUID.randomUUID().toString())
                .withAppName("demo")
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName(s)
                .withLicensePlate("XXYY")
                .withDataspace("default")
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

