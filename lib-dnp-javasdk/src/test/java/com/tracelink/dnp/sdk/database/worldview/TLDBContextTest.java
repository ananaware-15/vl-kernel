package com.tracelink.dnp.sdk.database.worldview;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.api.context.cache.InstanceCacheClient;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.QueryWithScope;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBProcessorChainRxBase;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.result.ReadResult;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;

import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.invocation.InvocationOnMock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.generateRandomDnpUsers;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isA;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.*;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class, WorkflowUtils.class, SchemaUtils.class})
public class TLDBContextTest {

    private ContextLogger logger = DnpLoggerFactory.builder().createLogger("TLDBClientRxImplTest");

    private Vertx vertx = Vertx.vertx();

    private final String APP_NAME = "TLDBClientRxImplTest";
    private final String DATASPACE = "default";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);

    private DbConfig dbConfig;
    private TLDBDelegator delegator;
    private TLDBProcessorChainRxBase clientRx;
    private DnpContextRx dnpContext = spy(DnpContextRx.class);
    private TLDatabaseRx tlDatabaseRx = mock(TLDatabaseRx.class);
    private TLDatabaseRx db = new TLDatabaseRxPositiveTestImp();
    private SolutionClient solutionClient = spy(SolutionClient.class);
    private static MetricClient metric;
    private static Timer timer;
    private static InstanceCacheClient cacheClient;
    private static ContextCache cache;
    S3ClientRxImpl s3ClientRx;

    @Before
    public void before() {

        dbConfig = DbConfig.builder()
                .setAppName(APP_NAME)
                .setDataspace(DATASPACE)
                .setDbName(DB_NAME)
                .build();

        delegator = TLDBDelegator.builder()
                .withVertx(vertx)
                .withDbName(dbConfig.getDbName())
                .withAppName(dbConfig.getAppName())
                .withDataspace(dbConfig.getDataspace())
                .withContextLogger(logger)
                .withModuleContext(ModuleContext.builder().build())
                .build();
        delegator = spy(delegator);
        clientRx = new TLDBProcessorChainRxBase(delegator);
        clientRx = spy(clientRx);
        doReturn(mock(TLAuthzTokenClient.class)).when(clientRx).getTokenClient();
        Whitebox.setInternalState(delegator, "internalDatabase", tlDatabaseRx);

        Whitebox.setInternalState(clientRx, "dnpContext", dnpContext);
        doReturn(spy(TransportClientRx.class)).when(dnpContext).transport();
        doReturn(spy(Headers.class)).when(dnpContext).headers();
        doNothing().when(delegator).recordRequestCount(any(TLDBMetricRegistry.TLDBMetricsEnum.class));
        doNothing().when(delegator).recordTimerMetricData(any(TLDBMetricRegistry.TLDBMetricsEnum.class),any(Timer.Sample.class));
        when(dnpContext.transport().events()).thenReturn(spy(EventClientRx.class));
        when(dnpContext.transport().messages()).thenReturn(spy(MessageClientRx.class));
        when(dnpContext.headers().event()).thenReturn(spy(EventHeaders.class));
        when(dnpContext.log()).thenReturn(logger);
        ConfigurationClient mockedConfigurationClient = mock(ConfigurationClient.class);
        when(mockedConfigurationClient.getValue(anyString(), any(), any())).thenReturn(true);
        when(dnpContext.configuration()).thenReturn(mockedConfigurationClient);


        when(tlDatabaseRx.getScopeIndexesFromPayload(anyString(), anyString(), anyMap())).thenReturn(Single.just(List.of()));
        when(tlDatabaseRx.getScopeIndexesFromQuery(any(QueryWithScope.class), anyString())).thenReturn(Single.just(List.of()));

        doReturn(Single.just(new PipelineRequestContextPack()))
                .when(clientRx)
                .requestProcessorChain(anyMap(), any(TLDBDelegator.WriteContextPack.class),
                        any(TLDBDelegator.class), anyMap(),anyMap());

        doReturn(Single.just(new PipelineRequestContextPack()))
                .when(clientRx)
                .requestProcessorChain(anyMap(), any(TLDBDelegator.WriteContextPack.class),
                        any(TLDBDelegator.class), anyMap(), anyMap(), any());

        doReturn(solutionClient).when(dnpContext).solution();
        doReturn("solutionId").when(solutionClient).id();


        TestUtils.setupThreading();
        metric = spy(MetricClient.class);
        when(dnpContext.metric()).thenReturn(metric);
        MockClock clock = new MockClock();
        MeterRegistry registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        timer = Timer.builder("temp").register(registry);
        when(metric.timer(any(), isA(String.class))).thenReturn(timer);

        cacheClient = mock(InstanceCacheClient.class);
        cache = mock(ContextCache.class);
        PowerMockito.mockStatic(WorkflowUtils.class);
        when(dnpContext.instanceCache()).thenReturn(cacheClient);
        when(cacheClient.createCache()).thenReturn(cache);

        PowerMockito.mockStatic(com.tracelink.wv.utils.common.util.schema.SchemaUtils.class);
        WorldviewClientRx worldviewClient = PowerMockito.mock(WorldviewClientRxImpl.class);
        when(dnpContext.worldview()).thenReturn(worldviewClient);
        s3ClientRx = PowerMockito.mock(S3ClientRxImpl.class);
        when(((WorldviewClientRxImpl)dnpContext.worldview()).getRawS3Client()).thenReturn(s3ClientRx);
        when(com.tracelink.wv.utils.common.util.schema.SchemaUtils.getAttachmentsMap(anyString(),any(),any(),any(),any())).thenReturn(Single.just(createMockAttachmentList()));

    }

    private Pair<String, List<Pair<String, RftFileAttachment>>> createMockAttachmentList() {
        // Create mock RftFileAttachment
        RftFileAttachment mockAttachment = mock(RftFileAttachment.class);

        // Create a mock Pair<String, RftFileAttachment>
        Pair<String, RftFileAttachment> attachmentPair = Pair.of("attachmentKey", mockAttachment);

        // Create a list of attachments
        List<Pair<String, RftFileAttachment>> attachmentList = new ArrayList<>();

        // Return a mock Pair with the solution ID and list of attachments
        return Pair.of("mockSolutionId", attachmentList);
    }

    @After
    public void after() {
        vertx.close();
    }

    @Test
    public void insertOneTest() {
        WriteContext mockContext = mockWriteContext();
        assertTrue(mockContext.isSkipDerivedFieldWithRelationshipLookup());

        AtomicReference<com.tracelink.wv.utils.common.model.context.WriteContext> context = new AtomicReference<>();
        WorldviewBatchWriteResult writeResult = TLDatabaseRxPositiveTestImp.MOCKING_SINGLE_BATCH_WRITE_RESULT;
        when(tlDatabaseRx.saveMany(any(), any(com.tracelink.wv.utils.common.model.context.WriteContext.class)))
                .thenAnswer(
                        invocationOnMock -> {
                            context.getAndSet((invocationOnMock.getArgument(1)));
                            return Single.just(writeResult);
                        });

        clientRx.insertOne(TLDBTestUtils.getRegularJson(), mockContext, true).blockingGet();
        assertTrue(context.get().isSkipDerivedFieldWithRelationshipLookup());
    }

    @Test
    public void insertManyTest() {
        WriteContext mockContext = mockWriteContext();
        assertTrue(mockContext.isSkipDerivedFieldWithRelationshipLookup());

        AtomicReference<com.tracelink.wv.utils.common.model.context.WriteContext> context = new AtomicReference<>();
        WorldviewBatchWriteResult writeResult = TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT;
        when(tlDatabaseRx.saveMany(any(), any(com.tracelink.wv.utils.common.model.context.WriteContext.class)))
                .thenAnswer(
                        invocationOnMock -> {
                            context.getAndSet((invocationOnMock.getArgument(1)));
                            return Single.just(writeResult);
                        });

        clientRx.insertMany(generateRandomDnpUsers(2), mockContext, true).blockingGet();
        assertTrue(context.get().isSkipDerivedFieldWithRelationshipLookup());
    }

    @Test
    public void saveOneTest() {
        WriteContext mockContext = mockWriteContext();
        mockTldbGetMany();
        assertTrue(mockContext.isSkipDerivedFieldWithRelationshipLookup());

        AtomicReference<com.tracelink.wv.utils.common.model.context.WriteContext> context = new AtomicReference<>();
        WorldviewBatchWriteResult writeResult = TLDatabaseRxPositiveTestImp.MOCKING_SINGLE_BATCH_WRITE_RESULT;
        when(tlDatabaseRx.saveMany(any(), any(com.tracelink.wv.utils.common.model.context.WriteContext.class),anyMap()))
                .thenAnswer(
                        invocationOnMock -> {
                            context.getAndSet((invocationOnMock.getArgument(1)));
                            return Single.just(writeResult);
                        });

        clientRx.saveOne(TLDBTestUtils.getRegularJson(), mockContext, true).blockingGet();
        assertTrue(context.get().isSkipDerivedFieldWithRelationshipLookup());
    }

    @Test
    public void saveManyTest() {
        WriteContext mockContext = mockWriteContext();
        mockTldbGetMany();
        assertTrue(mockContext.isSkipDerivedFieldWithRelationshipLookup());

        AtomicReference<com.tracelink.wv.utils.common.model.context.WriteContext> context = new AtomicReference<>();
        WorldviewBatchWriteResult writeResult = TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT;
        when(tlDatabaseRx.saveMany(any(), any(com.tracelink.wv.utils.common.model.context.WriteContext.class)))
                .thenAnswer(
                        invocationOnMock -> {
                            context.getAndSet((invocationOnMock.getArgument(1)));
                            return Single.just(writeResult);
                        });

        clientRx.saveMany(generateRandomDnpUsers(2), mockContext, true).blockingGet();
        assertTrue(context.get().isSkipDerivedFieldWithRelationshipLookup());
    }

    public WriteContext mockWriteContext() {
        WriteContext writeContext = new WriteContext();
        Whitebox.setInternalState(writeContext, "skipVerChk", false);
        Whitebox.setInternalState(writeContext, "contextLogger", logger);
        Whitebox.setInternalState(writeContext, "skipDerivedFieldWithRelationshipLookup", true);
        return writeContext;
    }

    private void mockTldbGetMany() {
        ReadResult.Builder builder = ReadResult.builder();
        ReadResult readResult = builder.build();
        doReturn(Single.just(readResult)).when(tlDatabaseRx).getMany(any(), any());
    }
}
