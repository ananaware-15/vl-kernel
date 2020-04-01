package com.tracelink.dnp.sdk.eventClient;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.redisclient.api.TLRedisClient;
import io.reactivex.Single;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.core.spi.cluster.ClusterManager;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.reactivex.core.Vertx;
import io.vertx.spi.cluster.hazelcast.HazelcastClusterManager;
import junit.framework.TestCase;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Date;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;

@RunWith(VertxUnitRunner.class)
@Ignore
public class TLEventBusClientTest extends TestCase {

    private Vertx vertx;
    private PrefixLookupManager prefixLookupManager;
    private Object asyncWait = new Object();
    private ModuleContext moduleContext;
    private static final String SERVERADDR = "localhost";
    private TLRedisClient redisClient;
    private static final int PORT = 8899;
    private ContextLogger contextLogger;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", TLEventBusClientTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", TLEventBusClientTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void setUp(TestContext context) throws Exception{

        moduleContext = ModuleContext.builder()
                .withDeploymentName("dep1")
                .withProvider("tracelink")
                .withModuleName("module-unit-test")
                .withBuildName("build1")
                .withAppName("app1")
                .build();
        JsonObject deployConfig = new JsonObject()
                .put("deploymentName", moduleContext.getDeploymentName())
                .put("provider", moduleContext.getProvider())
                .put("moduleName", moduleContext.getModuleName())
                .put("buildName", moduleContext.getBuildName())
                .put("appName", moduleContext.getAppName())
                .put("jar", moduleContext.getJar())
                .put("deployedAt", moduleContext.getDeployedAt());
        ClusterManager mgr = new HazelcastClusterManager();
        VertxOptions vertxOptions = new VertxOptions().setClusterManager(mgr);
        vertx = Vertx.rxClusteredVertx(vertxOptions).blockingGet();
        contextLogger =
                Utils.createLogger(vertx, "", "", "", TLEventBusClientTest.class, null);

        WorldviewClientsCache.getInstance().init(vertx);
        prefixLookupManager = Mockito.mock(PrefixLookupManagerVertex.class);

        Mockito.when(prefixLookupManager.getPrefix(any(), any(), any())).thenReturn(Single.just(moduleContext.getPrefix()));

        DeploymentOptions options = new DeploymentOptions();
        options.setConfig(deployConfig);
        options.setIsolationGroup("test");
        vertx.deployVerticle("com.tracelink.dnp.sdk.eventClient.testClasses.BootVerticle", options, (r) -> {
            synchronized (asyncWait){
                asyncWait.notify();
            }
        });
    }

    private HeadersInternalRequestHeaderV2 getHeaders(String eventName) {
        HeadersInternalRequestHeaderV2 headerV1 = new HeadersInternalRequestHeaderV2();
        headerV1.setEventName(eventName);
        headerV1.setIsMock(true);
        headerV1.setLicensePlate("lis");
        headerV1.setLocalizationCode("loc");
        headerV1.setCorrelationId("abcc");
        headerV1.setDataspace("default");

        HeaderContextV2 contextV1 = new HeaderContextV2();
        contextV1.setAuthzToken("Authz");
        contextV1.setOwnerId(uuid());
        contextV1.setAppName("demo");
        contextV1.setPublisher(uuid());
        contextV1.setTimestamp(new Date().getTime());
        headerV1.setContext(contextV1);
        return headerV1;
    }

    private Context setContext(String eventName) {
        HeadersInternalRequestHeaderV2 headers = getHeaders(eventName);
        var eventClient = new TLEventClient(vertx, prefixLookupManager, headers, contextLogger);
        var defaultClients = DefaultClients.builder()
                .withEvents(eventClient)
                .withAWSClient(null)
                .withDatabase(null)
                .build();
        Context handlerContext = DefaultContext.builder()
                .withClients(defaultClients)
                .withVertx(vertx)
                .withEventHeaders(headers).build();
        return handlerContext;
    }

    /**
     * Testing eventBus send Synchronous
     * @throws InterruptedException
     * @throws IOException
     * @throws ClassNotFoundException
     * @throws HttpCodedException
     */
    @Test
    public void testSend() throws InterruptedException, HttpCodedException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        HelloSchema req = new HelloSchema();
        req.setMessage("I am sent using RX");
        Context cont = setContext("demo:hello-request:v1");
        assertEquals("Hello: " + req.getMessage(),
                cont.client().events()
                        .send("demo:hello-request:v1", cont, req, HelloResponseSchema.class).getMessage());
    }

    /**
     * Testing Exception Handling in send Synchronous
     * @throws InterruptedException
     * @throws IOException
     * @throws ClassNotFoundException
     * @throws HttpCodedException
     */
    @Test(expected= HttpCodedException.class)
    public void testExceptionInSend() throws InterruptedException, HttpCodedException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        HelloSchema req = new HelloSchema();
        req.setMessage("I am sent using RX");
        Context cont = setContext("demo:npe-request:v1");

        cont.client().events()
                .send("demo:npe-request:v1", cont, req, HelloResponseSchema.class).getMessage();



    }

    /**
     * Testing eventBus send ASynchronous
     * @throws InterruptedException
     * @throws IOException
     * @throws ClassNotFoundException
     * @throws HttpCodedException
     */
    @Test
    public void testInSendRx() throws InterruptedException, HttpCodedException {
        synchronized (asyncWait){
            asyncWait.wait();
        }
        HelloSchema req = new HelloSchema();
        req.setMessage("I am sent using RX");
        Context cont = setContext("demo:hello-request:v1");

        cont.client().events()
                .sendRx("demo:hello-request:v1", cont, req, HelloResponseSchema.class)
                .doOnSuccess(r-> assertEquals("Hello: " + req.getMessage(), r.getMessage()))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete()
                .assertNoErrors()
                .assertNoTimeout();
    }


    /**
     * Testing Exception Handling in sendRx
     * @throws InterruptedException
     * @throws IOException
     * @throws ClassNotFoundException
     * @throws HttpCodedException
     */
    @Test
    public void testInvalid_NPE_Handler() throws InterruptedException, HttpCodedException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        HelloSchema req = new HelloSchema();
        req.setMessage("I am sent using RX");
        Context cont = setContext("demo:npe-request:v1");

        cont.client().events()
                .sendRx("demo:npe-request:v1", cont, req, HelloResponseSchema.class)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(HttpCodedException.class)
                .assertNoTimeout();
    }

    @After
    public void tearDown(TestContext context) {
        vertx.close();
    }

}

