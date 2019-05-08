package com.tracelink.tde.sdk.eventHandlers;

import com.github.fppt.jedismock.RedisServer;
import com.tracelink.redisclient.TLRedisClient;
import com.tracelink.redisclient.api.RedisClient;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.PrefixLookupManager;
import com.tracelink.tde.api.context.S3Client;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.tde.sdk.awsclient.TLAwsClient;
import com.tracelink.tde.sdk.awsclient.TLAwsRegistry;
import com.tracelink.tde.api.functional.Try;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.context.ModuleContext;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.utils.PrefixLookupManagerVertex;
import com.tracelink.tde.sdk.utils.ResourceUtils;
import io.reactivex.Single;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.VertxOptions;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.core.spi.cluster.ClusterManager;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.spi.cluster.hazelcast.HazelcastClusterManager;
import junit.framework.TestCase;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import prefixlookup.PrefixLookupRegistry;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.tracelink.tde.sdk.utils.Utils.uuid;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

@RunWith(VertxUnitRunner.class)
public class EventHandlerJarTest extends TestCase {

    private Vertx vertx;
    private Object asyncWait = new Object();
    private ModuleContext moduleContext;
    private static final String SERVERADDR = "localhost";
    private static final int PORT = 8899;
    private static final String REDIS_ROUTERING_HASH = "GLOBAL_ROUTERING_TABLE";
    protected final Logger logger = LoggerFactory.getLogger(EventHandlerJarTest.class);
    private TLEventClient eventClient;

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
    public void setUp(TestContext context) throws Exception{
        TLAwsRegistry.setAwsClient(Mockito.mock(TLAwsClient.class));

        ClusterManager mgr = new HazelcastClusterManager();
        VertxOptions vertxOptions = new VertxOptions().
                setWorkerPoolSize(50).
                setEventLoopPoolSize(10).
                setClusterManager(mgr);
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

//        // Build Redis server and client
//        RedisServer redisServer = RedisServer.newRedisServer(PORT);
//        redisServer.start();
//
//        RedisClient redisClient = TLRedisClient.builder(Vertx.vertx())
//                .withHost(SERVERADDR)
//                .withPort(PORT)
//                .withDatabase(1)
//                .build()
//                .rxInit()
//                .blockingGet();

//        PrefixLookupManager prefixLookupManager = new PrefixLookupManagerVertex.PrefixLookupManagerVertexBuilder(
//                SERVERADDR,
//                PORT,
//                vertx).build()
//                .init().blockingGet();

//        eventClient = new TLEventClient(vertx, prefixLookupManager);

        PrefixLookupManager prefixLookupManager = Mockito.mock(PrefixLookupManagerVertex.class);

        Mockito.when(prefixLookupManager.getPrefix(any(), any(), eq("demo:hello-request:v1")))
                .thenReturn(Single.just(moduleContext.getPrefix()));

        Mockito.when(prefixLookupManager.getPrefix(any(), any(), eq("demo:hello-reactive-request:v1")))
                .thenReturn(Single.just(moduleContext.getPrefix()));

        Mockito.when(prefixLookupManager.getPrefix(any(), any(), eq("demo:hello-request:v2")))
                .thenReturn(Single.just(moduleContext.getPrefix()));

        Mockito.when(prefixLookupManager.getPrefix(any(), any(), eq("demo:hello-request:v3")))
                .thenReturn(Single.just(moduleContext.getPrefix()));

        Mockito.when(prefixLookupManager.getPrefix(any(), any(), eq("demo:hello-request:v4")))
                .thenReturn(Single.just(moduleContext.getPrefix()));

        Mockito.when(prefixLookupManager.getPrefix(any(), any(), eq("demo:hello4-request:v2")))
                .thenReturn(Single.just(moduleContext.getPrefix()));

//        PowerMockito.mockStatic(PrefixLookupRegistry.class);
//
//        PowerMockito
//                .when(PrefixLookupRegistry.getPrefixLookupManager())
//                .thenReturn(prefixLookupManager);

        PrefixLookupRegistry.setPrefixLookupManager(prefixLookupManager);

//        // Prepare entries for routering table
//        String prepend = moduleContext.getAppName() + ":" + moduleContext.getProvider() + ":";
//        redisClient.rxSetHashWithKeyValue(REDIS_ROUTERING_HASH, prepend + "demo:hello-request:v1", moduleContext.getPrefix()).blockingGet();
//        redisClient.rxSetHashWithKeyValue(REDIS_ROUTERING_HASH, prepend + "demo:hello-reactive-request:v1", moduleContext.getPrefix()).blockingGet();
//        redisClient.rxSetHashWithKeyValue(REDIS_ROUTERING_HASH, prepend + "demo:hello-request:v2", moduleContext.getPrefix()).blockingGet();
//        redisClient.rxSetHashWithKeyValue(REDIS_ROUTERING_HASH, prepend + "demo:hello-request:v3", moduleContext.getPrefix()).blockingGet();
//        redisClient.rxSetHashWithKeyValue(REDIS_ROUTERING_HASH, prepend + "demo:hello-request:v4", moduleContext.getPrefix()).blockingGet();

        deployJar("jars/test_handler.jar")
                .subscribe( (x) -> {
                    deployJar("jars/test_handler2.jar").
                            subscribe( (x1) -> {
                                synchronized (asyncWait){
                                    asyncWait.notify();
                                }
                            });
                });
    }

    private Single<String> deployJar(String cp1) throws Exception{
        final URL resource = getClass().getClassLoader().getResource(cp1);

        final Try<Path> paths = ResourceUtils.expandJarToTempDirectory(resource.getPath());
        if (paths.isFailure()) {
            paths.getCause().printStackTrace();
            return Single.error(paths.getCause());
        }

        final Try<String> templateJavaName = ResourceUtils.createTemplateVerticle(paths.get());
        if (templateJavaName.isFailure()) {
            throw new IllegalStateException("Error creating temp boot file: " + templateJavaName.getCause().getMessage(),templateJavaName.getCause());
        }

        JsonObject deployConfig = new JsonObject()
                .put("jar", cp1)
                .put("deployedAt", paths.get().toString())
                .put("deploymentName", moduleContext.getDeploymentName())
                .put("provider", moduleContext.getProvider())
                .put("moduleName", moduleContext.getModuleName())
                .put("buildName", moduleContext.getBuildName())
                .put("appName", moduleContext.getAppName())
                .put("redisAddr", SERVERADDR)
                .put("redisPort", PORT);

        List<String> extraClasspath = Arrays.asList(paths.get().toString());

        DeploymentOptions options = new DeploymentOptions();
        options.setIsolationGroup(cp1);
        options.setExtraClasspath(extraClasspath);
        options.setConfig(deployConfig);
        // options.setInstances( 10 );

//        // Workers doesnt work
//        options.setMultiThreaded(true);
//        options.setWorker(true);
//        options.setWorkerPoolSize(10);
//        options.setWorkerPoolName("tlworker");

        logger.info("Loading verticle from jar: " + extraClasspath);
        return vertx.rxDeployVerticle("java:" + templateJavaName.get(), options);

    }

    @Test
    public void testHelloCrossApp() throws InterruptedException, IOException, ClassNotFoundException {
        System.out.println("Waiting for registration");
        synchronized (asyncWait){
            asyncWait.wait();
        }
        System.out.println("Registration complete");

        MultiMap headerMap = createHeader("demo:hello-request:v1");
        HelloSchema request = new HelloSchema();
        request.setMessage("From EventHandlerJarTest.java");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());
        final String encodedRequest = Json.encode(request);

        vertx.eventBus().rxSend(moduleContext.getPrefix() + "demo:hello-request:v1", encodedRequest, options)
            .doOnSuccess( rslt -> logger.info("Response: " + rslt.body()) )
            .test()
            .awaitDone( 5, TimeUnit.MINUTES )
            .assertComplete()
            .assertNoTimeout()
            .assertNoErrors();

    }

    @Test
    public void testHelloInApp() throws InterruptedException, IOException, ClassNotFoundException {
        System.out.println("Waiting for registration");
        synchronized (asyncWait){
            asyncWait.wait();
        }
        System.out.println("Registration complete ");


        MultiMap headerMap = createHeader("demo:hello-request:v2");
        HelloSchema request = new HelloSchema();
        request.setMessage("From EventHandlerJarTest.java");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());
        final String encodedRequest = Json.encode(request);

        vertx.eventBus().rxSend(moduleContext.getPrefix() + "demo:hello-request:v2", encodedRequest, options)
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
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        return headerMap;
    }

    private static Context setContext(String eventName) {
        HeadersInternalRequestHeaderV1 headers = getHeaders(eventName);
        Context handlerContext = new DefaultContext(headers);
        return handlerContext;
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

    @After
    public void tearDown(TestContext context) {
        vertx.close();
    }

}

