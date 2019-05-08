package com.tracelink.tde.sdk.TLAWSClient;

import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.PrefixLookupManager;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.context.ModuleContext;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.utils.PrefixLookupManagerVertex;
import io.reactivex.Single;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.core.spi.cluster.ClusterManager;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.reactivex.core.Vertx;
import io.vertx.spi.cluster.hazelcast.HazelcastClusterManager;
import junit.framework.TestCase;
import org.junit.*;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import prefixlookup.PrefixLookupRegistry;

import java.io.IOException;
import java.util.Date;
import java.util.concurrent.TimeUnit;

import static com.tracelink.tde.sdk.utils.Utils.uuid;
import static org.mockito.ArgumentMatchers.any;


@RunWith(VertxUnitRunner.class)
public class AWSClientTest extends TestCase {

    private Vertx vertx;
    private Object asyncWait = new Object();
    protected final Logger logger = LoggerFactory.getLogger(AWSClientTest.class);
    private ModuleContext moduleContext;
    private TLEventClient eventClient;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", AWSClientTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", AWSClientTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void setUp(TestContext context) {
        ClusterManager mgr = new HazelcastClusterManager();
        VertxOptions vertxOptions = new VertxOptions().setClusterManager(mgr);
        vertx = Vertx.rxClusteredVertx(vertxOptions).blockingGet();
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
        PrefixLookupManager prefixLookupManager = Mockito.mock(PrefixLookupManagerVertex.class);

        Mockito.when(prefixLookupManager.getPrefix(any(), any(), any())).thenReturn(Single.just(moduleContext.getPrefix()));

        eventClient = new TLEventClient(vertx, prefixLookupManager);
        eventClient = new TLEventClient(vertx, prefixLookupManager);
        DeploymentOptions options = new DeploymentOptions();
        options.setIsolationGroup("test");
        options.setConfig(deployConfig);
        vertx.deployVerticle("com.tracelink.tde.sdk.TLAWSClient.testClasses.BootVerticle", options, (r) -> {
            synchronized (asyncWait){
                asyncWait.notify();
            }
        });
    }

    private static HeadersInternalRequestHeaderV1 getHeaders(String eventName) {
        HeadersInternalRequestHeaderV1 headerV1 = new HeadersInternalRequestHeaderV1();
        headerV1.setEventName(eventName);
        headerV1.setIsMock(true);
        headerV1.setLicensePlate("lis");
        headerV1.setLocalizationCode("loc");
        headerV1.setCorrelationId("abcc");

        HeaderContextV1 contextV1 = new HeaderContextV1();
        contextV1.setAuthzToken("Autz");
        contextV1.setOwnerId(uuid());
        contextV1.setPublisher(uuid());
        contextV1.setTimestamp(new Date().getTime());
        headerV1.setContext(contextV1);
        return headerV1;
    }

    private static Context setContext(String eventName) {
        HeadersInternalRequestHeaderV1 headers = getHeaders(eventName);
        Context handlerContext = new DefaultContext(headers);
        return handlerContext;
    }

    /**
     * Testing S3 Connection
     * @throws InterruptedException
     * @throws IOException
     * @throws ClassNotFoundException
     * @throws HttpCodedException
     */
    @Test
    public void testS3Connection() throws InterruptedException, HttpCodedException {
        synchronized (asyncWait){
            asyncWait.wait();
        }
        HelloSchema req = new HelloSchema();
        req.setMessage("I am sent using RX");
        Context cont = setContext("demo:hello-request:v1");
        assertEquals("true",
                eventClient.send("demo:hello-request:v1", cont, req, HelloResponseSchema.class).getMessage());
    }


    /**
     * Testing SQS Connection
     * @throws InterruptedException
     * @throws IOException
     * @throws ClassNotFoundException
     * @throws HttpCodedException
     */
    @Ignore
    @Test
    public void testSQSConnection() throws InterruptedException, HttpCodedException {
        synchronized (asyncWait){
            asyncWait.wait();
        }

        HelloSchema req = new HelloSchema();
        req.setMessage("I am sent using RX");
        Context cont = setContext("demo:sqs-hello:v1");
        assertEquals("true",
                eventClient.send("demo:sqs-hello:v1", cont, req, HelloResponseSchema.class).getMessage());

    }


    @After
    public void tearDown(TestContext context) {
        vertx.close();
    }

}

