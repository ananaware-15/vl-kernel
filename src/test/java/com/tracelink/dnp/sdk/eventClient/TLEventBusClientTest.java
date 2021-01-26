package com.tracelink.dnp.sdk.eventClient;

import com.google.common.cache.Cache;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.annotations.testCases.schema.FooBarResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.FooBarSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.database.worldview.WorldviewDatabaseImpl;
import com.tracelink.dnp.sdk.eventClient.testClasses.BootVerticle;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.networkadminclient.SolutionIdCache;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.TestInjector;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.core.spi.cluster.ClusterManager;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.reactivex.core.Vertx;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.curator.test.TestingServer;
import org.junit.*;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.modules.junit4.rule.PowerMockRule;
import org.powermock.reflect.Whitebox;
import org.testcontainers.shaded.org.apache.commons.io.IOUtils;

import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyPair;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.powermock.api.mockito.PowerMockito.mock;

//TODO FIX THIS
@SuppressWarnings("deprecation")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(VertxUnitRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({SolutionIdCache.class})
public class TLEventBusClientTest {

    private static final List<String> SYSTEM_PROPERTIES = Arrays.asList("local", "disableRouting", "skipVaultInit", "debugVaultInst");
    private static Vertx vertx;
    private static TLOpaClient opaClient;
    private ModuleContext moduleContext;
    private PrefixLookupManager prefixLookupManager;
    private ContextLogger contextLogger;
    private static String deploymentId;
    private static TestingServer zkServer;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLEventBusClientTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        SYSTEM_PROPERTIES.forEach(prop -> System.setProperty(prop, "true"));
        Try.run(() -> zkServer = new TestingServer(2181, true));
        opaClient = mock(TLOpaClient.class);

        PowerMockito.mockStatic(SolutionIdCache.class);
        String solutionId = "xyz";
        PowerMockito.when(SolutionIdCache.getSolutionId(any(), any(), any(), any(EventClient.class)))
                .thenReturn(Maybe.just(solutionId));
        PowerMockito.when(SolutionIdCache.getSolutionId(any(), any(), any(), any(EventClientRx.class)))
                .thenReturn(Maybe.just(solutionId));
    }

    @AfterClass
    public static void after() throws IOException {
        SYSTEM_PROPERTIES.forEach(System::clearProperty);

        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLEventBusClientTest.class.getSimpleName());
        System.out.println("*************************************************************");
        if (Objects.nonNull(zkServer)) {
            zkServer.stop();
        }
        vertx.undeploy(deploymentId);
        vertx.close();
    }

    @Before
    public void setUp() throws MalformedURLException {

        JsonObject deployConfig = Try.of(() ->
                IOUtils.toString(this.getClass().getResourceAsStream("/localConfig.json"), Charset.defaultCharset()))
                .map((java.util.function.Function<String, JsonObject>) JsonObject::new).get();

        moduleContext = ModuleContext.builder()
                .withDeploymentName(deployConfig.getString("deploymentName"))
                .withProvider(deployConfig.getString("provider"))
                .withModuleName(deployConfig.getString("moduleName"))
                .withBuildName(deployConfig.getString("buildName"))
                .withAppName(deployConfig.getString("appName"))
                .withApplicationId(deployConfig.getString("applicationId"))
                .withConfigMap(deployConfig.getJsonObject(("moduleConfigMap")).getMap())
                .build();
        ApplicationContext.init(moduleContext);

        MicrometerMetricsOptions micrometerMetricsOptions =
                new MicrometerMetricsOptions()
                        .setPrometheusOptions(new VertxPrometheusOptions().setEnabled(true))
                        .setEnabled(true);

        ClusterManager mgr = new IgniteClusterManager();
        VertxOptions vertxOptions = new VertxOptions().setClusterManager(mgr).setMetricsOptions(micrometerMetricsOptions);
        vertx = Vertx.rxClusteredVertx(vertxOptions).blockingGet();
        contextLogger =
                Utils.createLogger("", "", "", TLEventBusClientTest.class, null, null);

        WorldviewClientsCache.getInstance().init(vertx);
        mockTLDBClientCache();
        //Clearing the ApplicationHealthCheck INSTANCE in case it was already initialized.
        Try.run(() -> FieldUtils.writeDeclaredStaticField(ApplicationHealthCheck.class, "INSTANCE", null, true));
        ApplicationHealthCheck.init(vertx.getDelegate(), 60000L);
        prefixLookupManager = Mockito.mock(PrefixLookupManagerVertex.class);

        Mockito.when(prefixLookupManager.getPrefix(any(), any(), any())).thenReturn(Single.just(moduleContext.getPrefix()));

        VaultKeyLoader vaultKeyLoader = Mockito.mock(VaultKeyLoader.class);
        KeyPair keyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);
        Mockito.when(vaultKeyLoader.getPublicKey()).thenReturn(Try.success(keyPair.getPublic()));
        Mockito.when(vaultKeyLoader.loadSecretFromVault()).thenReturn(Single.just(keyPair.getPublic()));
        TestInjector.setVaultKeyLoader(vaultKeyLoader);

        MPFTestBaseHelper.mockTlMessagePipelineManagerStart();

        Path currentRelativePath = Paths.get("");
        String targetClasses = currentRelativePath.toAbsolutePath().toString() + "/target/classes/";

        URL url = new URL("file:" + targetClasses);
        URL[] urls = {url};
        URLClassLoader classLoader = new URLClassLoader(urls);
        Thread.currentThread().setContextClassLoader(classLoader);

        DeploymentOptions options = new DeploymentOptions();
        options.setConfig(deployConfig);

        vertx.rxDeployVerticle(BootVerticle.class.getName(), options)
                .doOnSuccess(id -> deploymentId = id)
                .flatMap(id -> {
                    Path resourcesPath = Path.of(currentRelativePath.toAbsolutePath().toString() + "/src/test/resources");
                    return SchemasRepo.getInstance(vertx, contextLogger).getSchemasFromDirPath(resourcesPath);
                })
                .map(map -> map.entrySet().stream()
                        .filter(entry -> entry.getKey().startsWith("events/demo:") || entry.getKey().startsWith("events/foo:"))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)))
                .map((Function<Map<String, String>, ConcurrentHashMap<String, String>>) ConcurrentHashMap::new)
                .flatMapCompletable(map -> SchemasRepo.getInstance(vertx, contextLogger).appendSchemasForApp("demo", map))
                .test().awaitDone(10, TimeUnit.SECONDS);
    }

    // prepare all db will be use ahead.
    private void mockTLDBClientCache() {
        addTLDBClientMock("demo", "default");
        addTLDBClientMock("app1", "default");
    }

    private void addTLDBClientMock(String appName, String dataspace) {
        Cache<DbConfig, Database> wvClients = Whitebox.getInternalState(WorldviewClientsCache.class, "wvClients");
        Database db = WorldviewDatabaseImpl.builder().build();
        wvClients.put(getDbConfig(appName, dataspace), db);
    }

    private static DbConfig getDbConfig(String appName, String dataspace) {
        String dbName = String.format("%s-%s-db", appName, dataspace);
        return DbConfig.builder()
                .setDbName(dbName)
                .setAppName(appName)
                .setDataspace(dataspace)
                .build();
    }

    @After
    public void afterEach() {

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
        var builder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withLogger(contextLogger)
                .withVaultKeyLoader(mock(VaultKeyLoader.class))
                .withOpaClient(opaClient)
                .withPolicyLoader(mock(TLPolicyLoader.class));
        HeadersInternalRequestHeaderV2 headers = getHeaders(eventName);
        var eventClient = new TLEventClient(builder, prefixLookupManager, headers, contextLogger);
        var defaultClients = DefaultClients.builder()
                .withEvents(eventClient)
                .withAWSClient(null)
                .withDatabase(null)
                .build();

        return DefaultContext.builder()
                .withClients(defaultClients)
                .withVertx(vertx)
                .withEventHeaders(headers).build();
    }

    /**
     * Testing eventBus send Synchronous
     */
    @Test
    public void testSend() throws HttpCodedException {
        HelloSchema req = new HelloSchema();
        req.setMessage("I am sent using RX");

        Context cont = setContext("demo:hello-request:v1");
        String respMsg = cont.client().events()
                .send("demo:hello-request:v1", cont, req, HelloResponseSchema.class).getMessage();
        assertThat(respMsg, is("Hello: " + req.getMessage()));
    }

    @Test
    public void testSendViaProxy() throws HttpCodedException {
        FooBarSchema req = new FooBarSchema();
        req.setMessage("I am sent using proxy");

        Context cont = setContext("foo:bar:v1");
        String respMsg = cont.client().events()
                .send("foo:bar:v1", cont, req, FooBarResponseSchema.class).getMessage();
        assertThat(respMsg, is("Hello: " + req.getMessage()));
    }

    /**
     * Testing Exception Handling in send Synchronous
     */
    @Test(expected = HttpCodedException.class)
    public void testExceptionInSend() throws HttpCodedException {
        HelloSchema req = new HelloSchema();
        req.setMessage("I am sent using RX");

        Context cont = setContext("demo:npe-request:v1");
        cont.client().events()
                .send("demo:npe-request:v1", cont, req, HelloResponseSchema.class);
    }

    /**
     * Testing eventBus send ASynchronous
     */
    @Test
    public void testInSendRx() throws HttpCodedException {
        HelloSchema req = new HelloSchema();
        req.setMessage("I am sent using RX");

        Context cont = setContext("demo:hello-request:v1");
        cont.client().events()
                .sendRx("demo:hello-request:v1", cont, req, HelloResponseSchema.class)
                .doOnSuccess(resp -> assertThat(resp.getMessage(), is("Hello: " + req.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(15, TimeUnit.SECONDS)
                .assertComplete()
                .assertNoErrors()
                .assertNoTimeout();
    }


    /**
     * Testing Exception Handling in sendRx
     */
    @Test
    public void testInvalid_NPE_Handler() throws HttpCodedException {
        HelloSchema req = new HelloSchema();
        req.setMessage("I am sent using RX");

        Context cont = setContext("demo:npe-request:v1");
        cont.client().events()
                .sendRx("demo:npe-request:v1", cont, req, HelloResponseSchema.class)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(BadRequestException.class)
                .assertNoTimeout();
    }
}

