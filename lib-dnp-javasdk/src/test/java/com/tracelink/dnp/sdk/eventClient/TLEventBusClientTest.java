package com.tracelink.dnp.sdk.eventClient;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.redis.RedissonClientRegistry;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.ActionFetchMessageServiceMessageServiceTypeDef;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.routemanager.prefixlookup.impl.PrefixLookupManagerImpl;
import com.tracelink.dnp.sdk.annotations.testCases.schema.FooBarResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.FooBarSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.eventClient.testClasses.BootVerticle;
import com.tracelink.dnp.sdk.featureflags.FeatureFlagClientProviderImpl;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestInjector;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.testutils.redis.RedisServerForTest;
import com.tracelink.dnp.utils.JavaProxyUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.opus.clustermanager.redis.RedisClusterManager;
import com.tracelink.opus.clustermanager.redis.client.RedisClientConfig;
import com.tracelink.redisclient.metrics.RedissonMetricsProxy;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.VertxOptions;
import io.vertx.core.spi.cluster.ClusterManager;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.redisson.api.RedissonClient;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(VertxUnitRunner.class)
@PrepareForTest({RedisClusterManager.class})
public class TLEventBusClientTest {

    private static final List<String> SYSTEM_PROPERTIES =
            Arrays.asList("local", "disableRouting", "skipVaultInit", "debugVaultInst", "disableShutdown");
    private static Vertx vertx;
    private ModuleContext moduleContext;
    private PrefixLookupManager prefixLookupManager;
    private ContextLogger contextLogger;
    private TLCircuitBreakerConfig tlCircuitBreakerConfig;
    private String deploymentId;
    private static RedisClient redisClient;
    private static RedissonClient redissonClient;

    @BeforeClass
    public static void beforeAll() throws IOException {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLEventBusClientTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        TestUtils.setupMicrometerMetrics();

        SYSTEM_PROPERTIES.forEach(prop -> System.setProperty(prop, "true"));

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(TLEventBusClientTest.class);
        FeatureFlagClientProviderImpl.initialize(logger).blockingAwait();

        // Start Redis server
        RedisServerForTest.beforeClassUnique();
        var hostAndPort = RedisServerForTest.getRedisServerHostAndPort();
        String host = hostAndPort.getLeft();
        int port = hostAndPort.getRight();

        TLRedisClientConfig tlRedisClientConfig = new TLRedisClientConfig().withHost(host).withPort(port);
        redissonClient = RedissonClientRegistry.getProvider().getBlockingClient(tlRedisClientConfig).blockingGet();

        RedisClientConfig redisClientConfig = new RedisClientConfig().withHost(host).withPort(port).withTest(true);
        RedissonClient theClient = Try.of(() -> JavaProxyUtils.getProxyTarget(
                        CircuitBreakerProxy.class,
                        "target",
                        redissonClient,
                        RedissonClient.class))
                .getOrElseGet(ex -> {
                    System.err.println("Failed to retrieve RedissonClient from CircuitBreakerProxy: " + ex.getMessage());
                    ex.printStackTrace();
                    return redissonClient;
                });

        RedissonClient realClient = Try.of(() -> JavaProxyUtils.getProxyTarget(
                        RedissonMetricsProxy.class,
                        "target",
                        theClient,
                        RedissonClient.class))
                .getOrElseGet(ex -> {
                    System.err.println("Failed to retrieve RedissonClient from RedissonRxMetricsProxy: " + ex.getMessage());
                    ex.printStackTrace();
                    return theClient;
                });

        // Create Redis client for OCM dedicated Redis instance.
        // For test purposes, just point the OCM dedicated instance to localhost.
        // In production, the 2 clients point to different hosts.
        var ocmRedisClientConfig = RedisClientConfig.getDefaultConfig().withHost(host).withPort(port);
        var ocmRedissonClient = RedissonClientRegistry.getProvider()
                .getBlockingClient(new TLRedisClientConfig().withHost(host).withPort(port)).blockingGet();

        RedissonClient theOcmClient = Try.of(() -> JavaProxyUtils.getProxyTarget(
                        CircuitBreakerProxy.class,
                        "target",
                        ocmRedissonClient,
                        RedissonClient.class))
                .getOrElseGet(ex -> {
                    System.err.println(
                            "Failed to retrieve OCM RedissonClient from CircuitBreakerProxy: " + ex.getMessage());
                    return ocmRedissonClient;
                });

        RedissonClient realOcmClient = Try.of(() -> JavaProxyUtils.getProxyTarget(
                        RedissonMetricsProxy.class,
                        "target",
                        theOcmClient,
                        RedissonClient.class))
                .getOrElseGet(ex -> {
                    System.err.println(
                            "Failed to retrieve OCM RedissonClient from RedissonRxMetricsProxy: " + ex.getMessage());
                    return theOcmClient;
                });

        ClusterManager mgr = new RedisClusterManager(
                realClient, realOcmClient, redisClientConfig, ocmRedisClientConfig);

        MicrometerMetricsOptions micrometerMetricsOptions = new MicrometerMetricsOptions()
                .setPrometheusOptions(new VertxPrometheusOptions().setEnabled(true))
                .setEnabled(true);
        BackendRegistries.setupBackend(micrometerMetricsOptions, null);

        VertxOptions vertxOptions =
                new VertxOptions().setClusterManager(mgr).setMetricsOptions(micrometerMetricsOptions);
        vertx = Vertx.rxClusteredVertx(vertxOptions)
                .doOnError(Throwable::printStackTrace)
                .blockingGet();

        // Force this new Vertx instance to be used
        Try.run(() -> FieldUtils.writeDeclaredStaticField(VertxUtils.class, "instance", new VertxUtils(), true));
        VertxUtils.getInstance().init(vertx);

        Try.run(() -> FieldUtils.writeDeclaredStaticField(TLDBDelegatorsCache.class, "initialized", false, true));
        TLDBDelegatorsCache.getInstance().init(vertx);

        redisClient = mock(RedisClient.class);
        RedisClientHolder.setInstance(RedisEnvironment.getRedisAddr(), RedisEnvironment.getRedisPort(), redisClient);
    }

    @AfterClass
    public static void afterAll() throws IOException {
        SYSTEM_PROPERTIES.forEach(System::clearProperty);

        vertx.close();
        redissonClient.shutdown();
        RedisServerForTest.afterClassUnique();

        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLEventBusClientTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @SuppressWarnings({"ConstantConditions"})
    @Before
    public void setUp() throws IOException, URISyntaxException {

        JsonObject deployConfig = Try.of(() ->
                        IOUtils.toString(this.getClass().getResourceAsStream("/localConfig.json"), Charset.defaultCharset()))
                .flatMap(JsonObject::fromJson)
                .get();
        deployConfig.put("deployedAt", "src/test/java/com/tracelink/dnp/sdk/eventClient/testClasses");

        moduleContext = ModuleContext.builder()
                .withDeploymentName(deployConfig.getString("deploymentName"))
                .withProvider(deployConfig.getString("provider"))
                .withModuleName(deployConfig.getString("moduleName"))
                .withBuildName(deployConfig.getString("buildName"))
                .withAppName(deployConfig.getString("appName"))
                .withApplicationId(deployConfig.getString("applicationId"))
                .withConfigMap(deployConfig.getJsonObject(("moduleConfigMap")).getMap())
                .withDeployedAt(deployConfig.getString("deployedAt"))
                .build();

        tlCircuitBreakerConfig =
                deployConfig.at("moduleConfigMap.circuitBreakers.default", TLCircuitBreakerConfig.class);

        contextLogger = Utils.createStartUpLogger(TLEventBusClientTest.class, moduleContext);

        SecretClientRx secretClientRx = mock(SecretClientRx.class);
        when(secretClientRx.getGlobalSecret(anyString(), anyString()))
                .thenReturn(Single.just("good"));

        /*
         * Sets up mocked MPFConfigRetriever instance for testing by replacing the static singleton,
         * and mocks its relevant methods to return controlled test data.
         */
        MPFConfigRetriever spyRetriever = Mockito.spy(MPFConfigRetriever.getInstance());

        // Mock only the target method
        Mockito.doReturn(Single.just(new ActionFetchMessageServiceMessageServiceTypeDef()))
                .when(spyRetriever)
                .getConfigForMessageService("app1:app1-document-object-service");

        when(spyRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfo()));

        // Replace static INSTANCE with the spy
        Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFConfigRetriever.class, "INSTANCE", spyRetriever, true));
        MPFConfigRetriever.getInstance().init(vertx);

        // Replace static secretClientRx with test value
        Try.run(() -> FieldUtils.writeDeclaredStaticField(SMClientRxFactory.class, "secretClientRx", secretClientRx, true));

        prefixLookupManager = PowerMockito.mock(PrefixLookupManagerImpl.class);
        when(prefixLookupManager.hasEventRoute(any(), any())).thenCallRealMethod();
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    String appName = hdr.getContext().getAppName();
                    return Single.just(Pair.of(hdr, appName + ":"));
                });

        TestInjector.setVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER);

        MPFTestBaseHelper.mockTlMessagePipelineManagerStart();

        Path currentRelativePath = Paths.get("");
        String targetClasses = currentRelativePath.toAbsolutePath() + "/target/classes/";

        URL url = new URI("file:" + targetClasses).toURL();
        URL[] urls = {url};
        URLClassLoader classLoader = new URLClassLoader(urls);
        Thread.currentThread().setContextClassLoader(classLoader);

        DeploymentOptions options = new DeploymentOptions();
        options.setConfig(new io.vertx.core.json.JsonObject(deployConfig.getMap()));

        TLRedisClient tlRedisClient = Mockito.mock(TLRedisClient.class);
        doReturn(Single.just(tlRedisClient))
                .when(redisClient).init();
        Mockito.when(redisClient.rxGetHashFieldValue(eq("GLOBAL_MESSAGE_FLOW_SERVICES"), anyString()))
                .thenReturn(Single.just("[mockedMessageServiceFQN]"));

        vertx.rxDeployVerticle(BootVerticle.class.getName(), options)
                .doOnSuccess(id -> deploymentId = id)
                .flatMap(id -> {
                    Path resourcesPath = Path.of(currentRelativePath.toAbsolutePath() + "/src/test/resources");
                    return SchemasRepo.getInstance(vertx, contextLogger).getSchemasFromDirPath(resourcesPath);
                })
                .map(map -> map.entrySet().stream()
                        .filter(entry -> entry.getKey().startsWith("events/demo:")
                                || entry.getKey().startsWith("events/foo:"))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)))
                .flatMapCompletable(map -> SchemasRepo.getInstance(vertx, contextLogger)
                        .appendSchemasForApp("demo", map, moduleContext))
                .doOnError(ex -> contextLogger.error("Failed to deploy test verticle", ex))
                .test().awaitDone(10, TimeUnit.SECONDS);
    }

    @After
    public void afterEach() {
        vertx.rxUndeploy(deploymentId)
                .test().awaitDone(10, TimeUnit.SECONDS);
    }

    /**
     * Testing eventBus send Synchronous
     */
    @Test
    public void testSend() {
        MetricRegistry metricRegistry = new MetricRegistry();
        ModuleCollection.addItems(moduleContext, metricRegistry);

        HelloSchema req = new HelloSchema().withMessage("I am sent using RX");

        String topic = "demo:hello-request:v1";
        DnpContextRx context = getContext(topic);
        sendEventSuccess(context,
                topic,
                TLJsonObject.tlMapFrom(req).get(),
                HelloResponseSchema.class,
                resp -> {
                    contextLogger.info(">>>> testSend result: {}", resp.getMessage());
                    assertThat(resp.getMessage(), startsWith("Hello: " + req.getMessage()));
                });
    }

    @Test
    public void testSendViaProxy() {
        FooBarSchema req = new FooBarSchema();
        req.setMessage("I am sent using proxy");

        String topic = "foo:bar:v1";
        DnpContextRx context = getContext(topic);

        UnitTestUtils.sleep(5000);

        sendEventSuccess(context,
                topic,
                req,
                FooBarResponseSchema.class,
                resp -> {
                    String expectedStack = String.format("Stack[0]: [ app: %s, eventTopic: %s ]",
                            moduleContext.getApplicationName(), topic);
                    assertThat(resp.getMessage(), startsWith("Hello: " + req.getMessage()));
                    assertThat(resp.getMessage(), endsWith(expectedStack));
                });
    }

    /**
     * Testing Exception Handling in send
     */
    @Test
    public void testExceptionInSend() {
        System.out.println(">>> testExceptionInSend");

        HelloSchema req = new HelloSchema().withMessage("I am sent using RX");

        String topic = "demo:npe-request:v1";
        DnpContextRx context = getContext(topic);
        sendEventFailure(context, topic, req, BadRequestException.class);
    }

    @Test
    public void testCircuitBreakerSlowHandler() {
        System.out.println(">>> testCircuitBreakerSlowHandler");

        String topic = "demo:error-request:v1";
        DnpContextRx context = getContext(topic);
        HelloSchema req;

        // Prime the circuit breaker
        for (int i = 0; i < tlCircuitBreakerConfig.getMinimumNumberOfCalls() * 2; i++) {
            req = new HelloSchema().withMessage("I am sent using RX: " + i);
            sendEventSuccess(context, topic, req, HelloResponseSchema.class, resp -> {
            });
        }

        // Send a long event
        System.out.println(">>> Sending event that causes CB to open");
        long sleepTime = tlCircuitBreakerConfig.getSlowCallDurationThresholdMs() * 2;
        String msg = "Slow:" + sleepTime;
        req = new HelloSchema().withMessage(msg);
        sendEventSuccess(context, topic, req, HelloResponseSchema.class, resp -> {
        });

        TestUtils.sleep(100);

        // Next event should fail
        System.out.println(">>> Sending event while CB is open");
        sendEventFailure(context, topic, req, ServiceTemporaryUnavailableException.class);

        // Sleep a bit to let circuit breaker reset
        TestUtils.sleep(1000);

        // Next event should succeed
        System.out.println(">>> Sending event after CB transitions to HALF_OPEN");
        req = new HelloSchema().withMessage("I am fixed");
        sendEventSuccess(context, topic, req, HelloResponseSchema.class, resp -> {
        });
    }

    @Test
    public void testCircuitBreakerHandlerErrors() {
        System.out.println(">>> testCircuitBreakerHandlerErrors");

        String topic = "demo:error-request:v1";
        DnpContextRx context = getContext(topic);
        HelloSchema req;

        // Prime the circuit breaker
        for (int i = 0; i < tlCircuitBreakerConfig.getMinimumNumberOfCalls() * 2; i++) {
            req = new HelloSchema().withMessage("I am sent using RX: " + i);
            sendEventSuccess(context, topic, req, HelloResponseSchema.class, resp -> {
            });
        }

        // Send an event that causes an error
        System.out.println(">>> Sending event that causes CB to open");
        req = new HelloSchema().withMessage("InternalServerErrorException: Initial error");
        sendEventFailure(context, topic, req, InternalServerErrorException.class);
        TestUtils.sleep(10);

        // Send another event that causes an error, circuit should be open
        System.out.println(">>> Sending event while CB is open");
        req = new HelloSchema().withMessage("InternalServerErrorException: Second error");
        sendEventFailure(context, topic, req, ServiceTemporaryUnavailableException.class);

        // Sleep a bit to let circuit breaker reset
        TestUtils.sleep(1000);

        // Next event should succeed
        System.out.println(">>> Sending event after CB transitions to HALF_OPEN");
        req = new HelloSchema().withMessage("I am fixed");
        sendEventSuccess(context, topic, req, HelloResponseSchema.class, resp -> {
        });
    }

    private <T extends TLObject> void sendEventSuccess(DnpContextRx context,
                                                       String topic,
                                                       TLObject req,
                                                       Class<T> responseClass,
                                                       Consumer<T> doOnSuccess) {
        context.transport().events()
                .send(topic, req, responseClass)
                .doOnSuccess(doOnSuccess::accept)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    private void sendEventFailure(DnpContextRx context,
                                  String topic,
                                  TLObject req,
                                  Class<? extends Throwable> exceptionClass) {
        context.transport().events()
                .send(topic, req, HelloResponseSchema.class)
                .doOnEvent((ign, ex) -> {
                    if (Objects.isNull(ex)) {
                        System.out.println("ERROR expecting send event failure " + exceptionClass.getName());
                    } else {
                        ex.printStackTrace();
                    }
                })
                .test()
                .awaitCount(1)
                .assertError(ex -> {
                    assertThat(ex.getMessage(), not(containsString(exceptionClass.getName())));
                    if (!exceptionClass.isInstance(ex)) {
                        String msg = String.format("Unexpected exception [%s]; should be [%s]",
                                ex.getClass().getName(), exceptionClass.getName());
                        context.log().error(msg, ex);
                    }
                    return exceptionClass.isInstance(ex);
                })
                .assertNoTimeout();
    }

    private HeadersInternalRequestHeaderV2 getHeaders(String eventName) {
        HeaderContextV2 contextV1 = new HeaderContextV2()
                .withAuthzToken("Authz")
                .withOwnerId(uuid())
                .withAppName("demo")
                .withPublisher(uuid())
                .withTimestamp(new Date().getTime());

        return new HeadersInternalRequestHeaderV2()
                .withEventName(eventName)
                .withContextualOwner("co")
                .withProcessNetworkId("pnid")
                .withIsMock(true)
                .withLicensePlate("lis")
                .withLocalizationCode("loc")
                .withCorrelationId("abcc")
                .withDataspace("default")
                .withContext(contextV1);
    }

    private DnpContextRx getContext(String eventName) {
        HeadersInternalRequestHeaderV2 headers = getHeaders(eventName);
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withLogger(contextLogger)
                .withVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER)
                .withHeader(headers)
                .withMemcachedClientDelegateMap(Maps.newHashMap())
                .withPrefixLookupManager(prefixLookupManager)
                .withConfig(new JsonObject())
                .withPolicyVerifier(mock(PolicyVerifier.class))
                .buildRx()
                .map(DnpContextRx.class::cast)
                .blockingGet();
    }
}
