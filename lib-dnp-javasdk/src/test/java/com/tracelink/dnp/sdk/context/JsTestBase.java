package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.https.rx.HttpsClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.https.HttpsTestHelper;
import com.tracelink.dnp.sdk.context.https.rx.HttpsClientRxImpl;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.polyglot.CachedFileSystem;
import com.tracelink.dnp.sdk.polyglot.RestrictedFileSystem;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.After;
import org.junit.Before;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({MPFConfigRetriever.class, ProducerRegistry.class, KafkaProducer.class, MessageClientBase.class,
        DnpBaseMessageProcessorV2.class, DnpBaseDeciderProcessorV2.class, MPFPayloadScanner.class})
public class JsTestBase extends ContextTestHelper {
    protected static final long TIMEOUT = 15000;
    protected static final Path BASE_ROOT_DIRECTORY = Path.of("target/test-classes").toAbsolutePath();
    private static final Path NPM_DIRECTORY = BASE_ROOT_DIRECTORY.resolve("node_modules");

    protected DnpContextJs dnpContextJs;
    protected DnpContextRx dnpContext;
    protected MPFS3Helper mpfs3Helper;
    protected MPFS3Client mpfs3Client;
    protected S3ClientRx s3ClientRx;
    protected HttpsClientRx httpsClientRx;

    protected final String sourceCodeLocation;
    protected CachedFileSystem fileSystem;

    private ScheduledExecutorService executorService;

    public JsTestBase() {
        this("");
    }

    protected JsTestBase(String sourceCodeLocation) {
        this.sourceCodeLocation = sourceCodeLocation;
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        fileSystem = Mockito.spy(new RestrictedFileSystem(contextLogger, BASE_ROOT_DIRECTORY, NPM_DIRECTORY));

        executorService = Executors.newScheduledThreadPool(5);
        TestUtils.setupThreading(executorService);

        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    System.out.println(hdr.getEventName());
                    String appName = hdr.getContext().getAppName();
                    return Single.just(Pair.of(hdr, appName + ":"));
                });

        TLDBDelegatorsCache.getInstance().init(vertx);

        mpfs3Helper = mock(MPFS3Helper.class);
        s3ClientRx = mock(S3ClientRx.class);
        mpfs3Client = mock(MPFS3Client.class);
        Single<MPFKafkaMessageInternal> mpfKafkaMessageInternal = Single
                .just(createMockDeciderMPFKafkaMessageInternal(contextLogger));
        when(mpfs3Helper.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFContextReqsCarrier.class))).thenReturn(mpfKafkaMessageInternal);
        when(mpfs3Helper.getS3Client(any(MPFContextReqsCarrier.class), any(Message.class)))
                .thenReturn(Single.just(s3ClientRx));
        when(mpfs3Helper.getAndDecodeS3File(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenCallRealMethod();
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenCallRealMethod();
        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                anyString(), anyString(), anyBoolean(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        Mockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                        anyString(), anyString(), anyLong(), anyString(), any(S3ClientRx.class), any(ContextLogger.class)))
                .thenAnswer(invocation -> Single.just(io.vertx.core.json.Json.encode(invocation.getArgument(1))));
        when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(),
                any(MPFS3Client.class)))
                .thenAnswer(invocation -> Single.just(Json.encode(invocation.getArgument(1)).get()));

        HttpsTestHelper httpsTestHelper = new HttpsTestHelper();
        Triple<HttpsClientRx, HttpClient, HttpClientRequest> clientTriple =
                httpsTestHelper.mockHttpsClientForPost(true);
        httpsClientRx = clientTriple.getLeft();

        whenNew(MPFS3Client.class).withAnyArguments().thenReturn(mpfs3Client);
        whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        whenNew(HttpsClientRxImpl.class).withAnyArguments().thenReturn((HttpsClientRxImpl) httpsClientRx);

        JsonObject defaultConfig = new JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");

        HeadersInternalRequestHeaderV2 header = createRequestHeader();

        mockFeatureToggleClient();

        dnpContextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withPrefixLookupManager(prefixLookupManager)
                .withVertx(vertx)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyVerifier(mock(PolicyVerifier.class));
        dnpContext = (DnpContextRx) dnpContextBuilder
                .buildRx()
                .blockingGet();
        dnpContextJs = new DnpContextJs(dnpContext, moduleContext);

        mockStatic(MPFPayloadScanner.class);
        MPFPayloadScanner mpfPayloadScanner = PowerMockito.mock(MPFPayloadScanner.class);
        Mockito.when(mpfPayloadScanner.getPreSignedUrlFields(any(EventClientRx.class), anyString()))
                .thenReturn(Single.just(Collections.emptyList()));
        Mockito.when(MPFPayloadScanner.getInstance()).thenReturn(mpfPayloadScanner);
    }

    @After
    public void afterEach() {
        super.afterEach();

        shutdownSchedulers();
        ContextPoolHelper.testPoolEmpty();
    }

    protected void shutdownSchedulers() {
        TestUtils.restoreThreading();
        if (!executorService.isShutdown()) {
            executorService.shutdown();
            boolean term = Try.of(() -> executorService.awaitTermination(10, TimeUnit.SECONDS))
                    .onFailure(Throwable::printStackTrace)
                    .orElse(false);

            assertTrue(term);
        }
    }

    protected JsTestEntity createEntity() {
        return createEntity(dnpContextJs);
    }

    protected JsTestEntity createEntity(String funcName) {
        return createEntity(dnpContextJs, funcName);
    }

    protected JsTestEntity createEntity(DnpContextJs dnpContext) {
        return new JsTestEntity(sourceCodeLocation, ContextPoolHelper.getGraalContextPoolForHandler(), dnpContext);
    }

    protected JsTestEntity createEntity(DnpContextJs dnpContext, String funcName) {
        return new JsTestEntity(sourceCodeLocation, ContextPoolHelper.getGraalContextPoolForHandler(funcName), dnpContext, funcName);
    }

    protected HeadersInternalRequestHeaderV2 createRequestHeader() {
        return new HeadersInternalRequestHeaderV2()
                .withContextualOwner("contextOwner")
                .withContext(createHeaderContext("foo"))
                .withDataspace("default")
                .withEventName("foo:foo-bar:v1")
                .withLicensePlate("XXYY")
                .withLocalizationCode("en-US")
                .withFromMethod("pre-foo:pre-foo-bar:v1")
                .withProcessNetworkId("xyz")
                .withPartnerNetworkNodeId(uuid())
                .withBusinessObjectTypeId(uuid())
                .withStack(Map.of(
                        "0", "local|pre-foo|module-pre-foo|pre-foo-bar:v0",
                        "1", "local|pre-foo|module-pre-foo|pre-foo-bar:v1",
                        "2", "local|foo|module-foo|foo:foo-bar:v1"
                ));
    }

    protected HeadersInternalResponseHeaderV2 createResponseHeader(String appName) {
        return new HeadersInternalResponseHeaderV2()
                .withContext(createHeaderContext(appName))
                .withDataspace("default")
                .withEventName("foo:foo-bar:v1")
                .withLicensePlate("XXYY-ZZZZ")
                .withProcessNetworkId("xyz");
    }

    private HeaderContextV2 createHeaderContext(String appName) {
        return new HeaderContextV2()
                .withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withAppName(appName)
                .withTimestamp(utcNow());
    }
}
