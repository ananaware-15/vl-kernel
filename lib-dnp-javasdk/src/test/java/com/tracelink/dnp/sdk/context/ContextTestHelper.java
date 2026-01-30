package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.ElasticsearchClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.featureflags.FeatureFlags;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.polyglot.CachedFileSystem;
import com.tracelink.dnp.polyglot.RestrictedFileSystem;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.TLBaseVerticle;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.cache.ContextCacheRepo;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.worldview.MemcachedClientImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.factory.TLS3ClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxCacheAdapter;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.LocalFileSystem;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.util.AwsUtils;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Context;
import io.vertx.core.Handler;
import io.vertx.core.file.FileSystem;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.RandomUtils;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doReturn;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({DnpContextImpl.class, DnpContextRxImpl.class, BackendRegistries.class, DefaultMetricRegistry.class,
        MPFConfigRetriever.class, Schedulers.class,
        KafkaProducer.class, MPFMessagePipelineManagerRegistry.class, SMClientRxFactory.class,
        SolutionIdCache.class, MPFKafkaProducer.class, VertxUtils.class, FeatureToggleClient.class, FeatureFlags.class,
        DnpContextRx.class, TLRedisClientRegistry.class, RequestMessageUtils.class, AwsUtils.class,
        NotificationMessageUtils.class, MessageUtils.class, RedisClientHolder.class, MultiRegionMessageUtils.class,
        MPFPayloadScanner.class, MPFRedisClient.class})
public class ContextTestHelper {

    protected static final Path BASE_ROOT_DIRECTORY = Path.of("target/test-classes").toAbsolutePath();
    private static final Path NPM_DIRECTORY = BASE_ROOT_DIRECTORY.resolve("node_modules");

    protected static Vertx vertx;
    protected static EventBus eventBus;
    protected static S3ClientRx s3ClientRx;
    protected final CountDownLatchHelper verticleMessengerCountDown = new CountDownLatchHelper(1);
    protected JsonObject defaultConfig;
    protected HeadersInternalRequestHeaderV2 header;
    protected ModuleContext moduleContext;
    protected DnpContextBuilder dnpContextBuilder;
    protected ApplicationCoordinator applicationCoordinator;
    protected CachedFileSystem fileSystem;

    protected static final String SOLUTION_ID = "xyz";

    @Mock
    protected ContextLogger contextLogger;

    @Mock
    protected MessageConsumer<String> messageConsumer;

    @Spy
    protected Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap =
            Maps.newConcurrentMap();

    @Mock
    protected VaultKeyLoader vaultKeyLoader;

    @Mock
    protected VaultClient vaultClient;

    @Mock
    protected RedisClient redisClient;

    @Mock
    protected TLRedisClient tlRedisClient;

    protected ScheduledExecutorService timerClientExecutorService;
    private final AtomicBoolean messageConsumerRegistered = new AtomicBoolean();
    private static boolean manualAwsMocks = false;

    @BeforeClass
    public static void beforeTestClass() {
        vertx = VertxHelper.init();
        eventBus = Mockito.spy(vertx.eventBus());
        s3ClientRx = Mockito.mock(S3ClientRx.class);

        Mockito.when(vertx.eventBus()).thenReturn(eventBus);
        VertxUtils.getInstance().init(vertx);
        MPFTestBaseHelper.beforeAll();
    }

    @AfterClass
    public static void afterTestClass() {
        VertxHelper.close();
    }

    @Before
    public void beforeEach() throws Exception {
        System.setProperty("local", "true");

        defaultConfig = getDefaultConfig();
        moduleContext = buildModuleContext(defaultConfig);
        TestUtils.setupVertxHttpClientSuccess(vertx);

        FileSystem fs = new LocalFileSystem();
        io.vertx.core.Vertx vertxDelegate = Mockito.spy(vertx.getDelegate());
        when(vertxDelegate.fileSystem()).thenReturn(fs);

        timerClientExecutorService = Executors.newSingleThreadScheduledExecutor();
        setupVertxTimerMocks(timerClientExecutorService);

        TestUtils.setupThreading();
        MetricTestUtils.setupRegistry();

        s3ClientRx = Mockito.mock(S3ClientRx.class);

        mockAWSClient();
        mockAWSClientRx();

        vaultClient = PowerMockito.mock(VaultClient.class);
        mockSecretClientRx(vaultClient);
        mockSolutionClient();
        mockFeatureToggleClient();

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(this.getClass()));
        when(contextLogger.createChildLogger()).thenReturn(contextLogger);
        when(contextLogger.createChildLogger(anyString())).thenReturn(contextLogger);

        //noinspection unchecked
        messageConsumer = mock(MessageConsumer.class);
        when(messageConsumer.toFlowable()).thenReturn(Flowable.empty());
        when(messageConsumer.isRegistered()).thenAnswer(inv -> messageConsumerRegistered.get());
        when(messageConsumer.rxUnregister()).thenAnswer(inv -> {
            messageConsumerRegistered.set(false);
            return Completable.complete();
        });

        vaultKeyLoader = TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER;
        memcachedClientDelegateMap = Maps.newConcurrentMap();

        header = createRequestHeader("foo:foo-bar:v1");
        redisClient = PowerMockito.mock(RedisClient.class);
        tlRedisClient = PowerMockito.mock(TLRedisClient.class);
        doReturn(Single.just(tlRedisClient)).when(redisClient).init();

        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance(any())).thenReturn(redisClient);
        PowerMockito.when(RedisClientHolder.getInstance(anyString(), anyInt(), any())).thenReturn(redisClient);

        MPFTestBaseHelper.beforeAll();
        MPFTestBaseHelper.initMocks();

        verticleMessengerCountDown.reset();
        var altLogger = UnitTestUtils.createUnitTestLogger(getClass());
        var verticleMessenger = new VerticleMessenger(vertx, moduleContext, altLogger, verticleMessengerCountDown::countDown);
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                Mockito.spy(metricRegistry),
                new ContextCacheRepo(),
                new ModuleCircuitBreakerRegistry(moduleContext, metricRegistry, verticleMessenger));
        ResourceCircuitBreakerRegistry.getInstance().registerMessenger(verticleMessenger);

        fileSystem = Mockito.spy(new RestrictedFileSystem(contextLogger, BASE_ROOT_DIRECTORY, NPM_DIRECTORY));

        applicationCoordinator = ApplicationCoordinator.builder()
                .withVertx(vertx)
                .withMessenger(verticleMessenger)
                .withMetricRegistry(metricRegistry)
                .withModuleInfo(moduleContext)
                .withFileSystem(fileSystem)
                .withLogger(altLogger)
                .withAdditionalAllowedClasses(List.of("com.tracelink.dnp.sdk.featureflags.PolyglotFeatureFlagClientProvider"))
                .build()
                .get();
    }

    @After
    public void afterEach() {
        if (!timerClientExecutorService.isShutdown()) {
            timerClientExecutorService.shutdown();
            boolean term = Try.of(() -> timerClientExecutorService.awaitTermination(5, TimeUnit.SECONDS))
                    .onFailure(Throwable::printStackTrace)
                    .orElse(false);

            assertThat(term, is(true));
        }

        VerticleMessenger messenger = ModuleCollection.getItem(moduleContext, VerticleMessenger.class);
        ResourceCircuitBreakerRegistry.getInstance().unregisterMessenger(messenger);
        ModuleCollection.removeAll(moduleContext);
        manualAwsMocks = false;
    }

    public static void mockAWSClient() {
        mockAWSClient(PowerMockito.mock(S3Client.class),
                PowerMockito.mock(ElasticsearchClient.class),
                PowerMockito.mock(MemcachedClientImpl.class));
    }

    public static void mockAWSClient(S3Client s3Client,
                                     ElasticsearchClient elasticsearchClient,
                                     MemcachedClientImpl memcachedClientImpl) {
        PowerMockito.spy(DnpContextImpl.class);
        Try.run(() -> {
            PowerMockito.doReturn(s3Client).when(DnpContextImpl.class,
                    "getS3",
                    any(Vertx.class),
                    any(ModuleContext.class),
                    any(TLAuthzTokenClient.class),
                    any(RedisClient.class),
                    any(DnpContext.class),
                    anyBoolean());
            PowerMockito.doReturn(elasticsearchClient).when(DnpContextImpl.class,
                    "getElasticsearch",
                    any(Vertx.class),
                    any(EventHeaders.class),
                    any(ContextLogger.class),
                    any(ModuleContext.class),
                    any(TLAuthzTokenClient.class),
                    any(RedisClient.class),
                    any(DnpContextImpl.class),
                    anyBoolean());
            PowerMockito.doReturn(memcachedClientImpl).when(DnpContextImpl.class,
                    "buildMemcachedClient",
                    any(MemcachedClientDelegate.class),
                    any(Vertx.class),
                    any(ModuleContext.class),
                    any(TLAuthzTokenClient.class),
                    any(DnpContextImpl.class),
                    anyBoolean());
        });


    }

    public static void mockAWSClientRx() {
        if (!manualAwsMocks) {
            mockAWSClientRx(s3ClientRx,
                    PowerMockito.mock(ElasticsearchClientRx.class),
                    PowerMockito.mock(MemcachedClientRxImpl.class),
                    Mockito.mock(TLS3ClientRx.class));
        }
    }

    public static void mockAWSClientRx(S3ClientRx s3ClientRx,
                                       ElasticsearchClientRx elasticsearchClientRx,
                                       MemcachedClientRxImpl memcachedClientRxImpl,
                                       TLS3ClientRx tls3ClientRx) {
        manualAwsMocks = true;
        PowerMockito.spy(DnpContextRxImpl.class);
        Try.run(() -> {
            PowerMockito.doReturn(s3ClientRx).when(DnpContextRxImpl.class,
                    "getS3",
                    any(Vertx.class),
                    any(ModuleContext.class),
                    any(TLAuthzTokenClient.class),
                    any(RedisClient.class),
                    any(S3ClientRxCacheAdapter.class),
                    any(DnpContextRx.class),
                    anyBoolean(),
                    any());
            PowerMockito.doReturn(elasticsearchClientRx).when(DnpContextRxImpl.class,
                    "getElasticsearch",
                    any(Vertx.class),
                    any(EventHeaders.class),
                    any(ContextLogger.class),
                    any(ModuleContext.class),
                    any(TLAuthzTokenClient.class),
                    any(RedisClient.class),
                    any(DnpContextRxImpl.class),
                    anyBoolean());
            PowerMockito.doReturn(memcachedClientRxImpl).when(DnpContextRxImpl.class,
                    "buildMemcachedClient",
                    any(MemcachedClientDelegate.class),
                    any(Vertx.class),
                    any(ModuleContext.class),
                    any(TLAuthzTokenClient.class),
                    any(DnpContextRxImpl.class),
                    anyBoolean());

            // To mock the TLS3ClientRx client.
            TLS3ClientRxFactory mockFactory = mock(TLS3ClientRxFactory.class);
            when(mockFactory.createClient()).thenReturn(tls3ClientRx);
            PowerMockito.whenNew(TLS3ClientRxFactory.class)
                    .withArguments(any(ElasticsearchClientRx.class), any(S3ClientRx.class), any(ContextLogger.class), any())
                    .thenReturn(mockFactory);
        });
    }

    public static void mockSecretClientRx() {
        mockSecretClientRx(PowerMockito.mock(VaultClient.class));
    }

    public static void mockSecretClientRx(VaultClient vaultClientRx) {
        PowerMockito.spy(SMClientRxFactory.class);
        Try.run(() ->
                PowerMockito.doReturn(Maybe.just(vaultClientRx)).when(SMClientRxFactory.class,
                        "getInstance",
                        any(DnpContextBuilder.class),
                        any(TransportClientRx.class),
                        any(ConfigurationClient.class)));
    }

    protected TLDBDelegator prepareMockTLDBClient() {
        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.isWvEnabled()).thenReturn(true);
        PowerMockito.when(EnvironmentUtils.getEventProcessorBufferSize()).thenReturn(256);

        TLDBDelegator tldbDelegator = PowerMockito.mock(TLDBDelegator.class);

        TLDBDelegatorsCache tldbDelegatorsCache = PowerMockito.mock(TLDBDelegatorsCache.class);
        PowerMockito.when(tldbDelegatorsCache.getClient(any(Vertx.class), any(ModuleContext.class),
                any(DbConfig.class)))
                .thenReturn(Maybe.just(tldbDelegator));

        PowerMockito.mockStatic(TLDBDelegatorsCache.class);
        PowerMockito.when(TLDBDelegatorsCache.getInstance()).thenReturn(tldbDelegatorsCache);

        return tldbDelegator;
    }

    private final Map<Long, ScheduledFuture<?>> timerMap = Maps.newHashMap();

    protected void setupVertxTimerMocks(ScheduledExecutorService executorService) {
        PowerMockito.doAnswer(inv -> {
            long timerId = RandomUtils.nextLong();
            Long delay = inv.getArgument(0);
            Handler<Long> handler = inv.getArgument(1);
            var future = executorService.schedule(() -> {
                handler.handle(timerId);
                timerMap.remove(timerId);
            }, delay, TimeUnit.MILLISECONDS);

            timerMap.put(timerId, future);
            return timerId;
        }).when(vertx).setTimer(anyLong(), any());

        PowerMockito.doAnswer(inv -> {
            long timerId = RandomUtils.nextLong();
            Long delay = inv.getArgument(0);
            Handler<Long> handler = inv.getArgument(1);
            var future = executorService.scheduleAtFixedRate(() -> handler.handle(timerId),
                    delay,
                    delay,
                    TimeUnit.MILLISECONDS);

            timerMap.put(timerId, future);
            return timerId;
        }).when(vertx).setPeriodic(anyLong(), any());

        PowerMockito.doAnswer(inv -> {
            Handler<Void> handler = inv.getArgument(0);
            executorService.submit(() -> handler.handle(null));
            return null;
        }).when(vertx).runOnContext(any());

        PowerMockito.doAnswer(inv -> {
            Long timerId = inv.getArgument(0);
            if (timerMap.containsKey(timerId)) {
                timerMap.get(timerId).cancel(true);
                timerMap.remove(timerId);
                return true;
            } else {
                return false;
            }
        }).when(vertx).cancelTimer(anyLong());
    }

    protected void mockVertxTimer(long timerId) {
        PowerMockito.doAnswer(inv -> {
            Handler<Long> handler = inv.getArgument(1);
            handler.handle(timerId);
            return timerId;
        }).when(vertx).setTimer(anyLong(), any());
    }

    protected void mockVertxTimerForTimedPeriodicTask(ScheduledExecutorService executorService,
                                                      long timerId,
                                                      long periodicId) {
        PowerMockito.doAnswer(inv -> {
            Handler<Long> handler = inv.getArgument(1);
            // Schedule the mocked setPeriodic() execution to mimic the Vertx timer
            executorService.schedule(() -> handler.handle(periodicId),
                    inv.getArgument(0),
                    TimeUnit.MILLISECONDS);
            return timerId;
        }).when(vertx).setTimer(anyLong(), any());
    }

    protected static void mockSolutionClient() {
        // Mock solution ID retrieval from cache
        PowerMockito.spy(SolutionIdCache.class);
        PowerMockito.when(SolutionIdCache.getSolutionId(isA(String.class), isA(String.class), isA(String.class), isNull(),
                any(EventClientRx.class), any(ContextLogger.class), isA(Boolean.class)))
                .thenReturn(Single.just(SOLUTION_ID));
        PowerMockito.when(SolutionIdCache.getSolutionId(isA(String.class), isA(String.class), isA(String.class), isNull(),
                any(EventClient.class), any(ContextLogger.class), isA(Boolean.class)))
                .thenReturn(Try.success(SOLUTION_ID));
        PowerMockito.when(SolutionIdCache.getSolutionId(isA(String.class), isA(String.class), isA(String.class), isA(String.class),
                any(EventClient.class), any(ContextLogger.class), isA(Boolean.class)))
                .thenReturn(Try.success(SOLUTION_ID));
        PowerMockito.when(SolutionIdCache.getSolutionId(isA(String.class), isA(String.class), isNull(), isA(String.class),
                any(EventClient.class), any(ContextLogger.class), isA(Boolean.class)))
                .thenReturn(Try.success(SOLUTION_ID));
        PowerMockito.when(SolutionIdCache.getSolutionId(isA(String.class), isNull(), isNull(), isA(String.class),
                any(EventClient.class), any(ContextLogger.class), isA(Boolean.class)))
                .thenReturn(Try.success(SOLUTION_ID));
        PowerMockito.when(SolutionIdCache.getSolutionId(isA(String.class), isA(String.class), isA(String.class), isA(String.class),
                any(EventClientRx.class), any(ContextLogger.class), isA(Boolean.class)))
                .thenReturn(Single.just(SOLUTION_ID));
        PowerMockito.when(SolutionIdCache.getSolutionId(isA(String.class), isA(String.class), isNull(), isA(String.class),
                any(EventClientRx.class), any(ContextLogger.class), isA(Boolean.class)))
                .thenReturn(Single.just(SOLUTION_ID));
        PowerMockito.when(SolutionIdCache.getSolutionId(isA(String.class), isNull(), isNull(), isA(String.class),
                any(EventClientRx.class), any(ContextLogger.class), isA(Boolean.class)))
                .thenReturn(Single.just(SOLUTION_ID));
    }

    public static void mockFeatureToggleClient() {
        // We now need to mock out the feature flag creation
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(FeatureToggleClient.initialize(any(DnpContextRxImpl.class)))
                .thenReturn(Completable.complete());
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContext.class)))
                .thenReturn(false);
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(false);
        PowerMockito.when(FeatureToggleClient.checkRx(anyString(), anyBoolean(), any()))
                .thenReturn(Single.just(false));
    }

    public static void mockFeatureToggleClientCheck(String flag, boolean value) {
        mockFeatureToggleClient();
        PowerMockito.when(FeatureToggleClient.check(eq(flag), anyBoolean(), any(DnpContext.class))).thenReturn(value);
        PowerMockito.when(FeatureToggleClient.check(eq(flag), anyBoolean(), any(DnpContextRx.class))).thenReturn(value);
    }

    protected TLApplicationVerticle createTLApplicationVerticle() {
        VerticleMessenger messenger = ModuleCollection.getItem(moduleContext, VerticleMessenger.class);
        return createTLApplicationVerticle(moduleContext, messenger);
    }

    protected TLApplicationVerticle createTLApplicationVerticle(ModuleContext moduleContext,
                                                                VerticleMessenger messenger) {
        var verticle = new TLApplicationVerticle();
        verticle.init(vertx.getDelegate(), Mockito.mock(Context.class));
        verticle.setMessageRegistries(new TLMessageHandlerRegistry());

        Whitebox.setInternalState(verticle, moduleContext, TLBaseVerticle.class);
        Whitebox.setInternalState(verticle, messenger, TLBaseVerticle.class);
        Whitebox.setInternalState(verticle, contextLogger, TLBaseVerticle.class);
        Whitebox.setInternalState(verticle, vaultKeyLoader, TLApplicationVerticle.class);
        Whitebox.setInternalState(verticle, applicationCoordinator, TLApplicationVerticle.class);

        var config = new io.vertx.core.json.JsonObject(defaultConfig.getMap());
        Whitebox.setInternalState(verticle, config, TLBaseVerticle.class);

        PolicyVerifier policyVerifier = PowerMockito.mock(PolicyVerifier.class);
        Whitebox.setInternalState(verticle, policyVerifier, TLApplicationVerticle.class);

        PrefixLookupManager prefixLookupManager = PowerMockito.mock(PrefixLookupManager.class);
        Whitebox.setInternalState(verticle, prefixLookupManager, TLBaseVerticle.class);

        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCircuitBreakerRegistry registry =
                new ModuleCircuitBreakerRegistry(moduleContext, metricRegistry, messenger);
        Whitebox.setInternalState(verticle, registry, TLBaseVerticle.class);
        ModuleCollection.addItems(moduleContext, metricRegistry);

        return verticle;
    }

    protected DnpContextBuilder fillContextBuilder(DnpContextBuilder builder) {
        return builder.withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withVertx(vertx)
                .withPrefixLookupManager(PowerMockito.mock(PrefixLookupManager.class))
                .withApplicationCoordinator(applicationCoordinator)
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class))
                .withHandlerDisableLinking(false);
    }

    protected JsonObject getDefaultConfig() {
        JsonObject config = new JsonObject();
        config.put("initialOwner", "test");
        config.put("initialInternalDataSpace", "test");
        config.put("initialOutboundDataSpace", "test");

        return config;
    }

    protected ModuleContext buildModuleContext(JsonObject moduleConfig) {
        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject();
        config.put("deploymentName", "dep1");
        config.put("provider", "tracelink");
        config.put("moduleName", "module-unit-test");
        config.put("buildName", "build1");
        config.put("appName", "test");
        config.put("applicationId", uuid());
        config.put("manifestId", uuid());
        config.put("deployedAt", ".");
        config.put("moduleConfigMap", new io.vertx.core.json.JsonObject(moduleConfig.getMap()));

        return ModuleContext.builder(config).build();
    }

    protected HeadersInternalRequestHeaderV2 createRequestHeader(String eventName) {
        return new HeadersInternalRequestHeaderV2()
                .withContextualOwner("contextualOwner")
                .withContext(createHeaderContext())
                .withDataspace("default")
                .withEventName(eventName)
                .withLicensePlate("XXYY")
                .withProcessNetworkId("xyz");
    }

    protected HeadersInternalResponseHeaderV2 createResponseHeader(String eventName) {
        return new HeadersInternalResponseHeaderV2()
                .withContext(createHeaderContext())
                .withDataspace("default")
                .withEventName(eventName)
                .withLicensePlate("XXYY")
                .withProcessNetworkId("xyz");
    }

    private HeaderContextV2 createHeaderContext() {
        return new HeaderContextV2()
                .withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withAppName("qe")
                .withTimestamp(utcNow());
    }
}
