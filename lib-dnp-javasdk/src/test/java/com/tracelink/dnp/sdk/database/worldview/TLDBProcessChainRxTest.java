package com.tracelink.dnp.sdk.database.worldview;

import com.arangodb.velocypack.VPackSlice;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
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
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBProcessorChainRxBase;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.result.ReadResult;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import com.tracelink.wv.client.result.WriteResultEntry;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.common.util.VPackUtils;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.rule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.map.HashedMap;
import org.apache.commons.lang3.tuple.MutableTriple;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.DEFAULT_DELETE_MANY_LIMIT;
import static com.tracelink.dnp.sdk.context.worldview.utils.WvUtils.DEFAULT_MAX_PAYLOAD_SIZE_KB;
import static com.tracelink.dnp.sdk.context.worldview.utils.WvUtils.DEFAULT_WARN_PAYLOAD_SIZE_KB;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_READ_RESULT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetDeleteBatchResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetWriteBatchResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetWriteResult;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;

@PrepareForTest({SubTypeUtils.class, SchemaUtils.class})
@RunWith(PowerMockRunner.class)
public class TLDBProcessChainRxTest {

    private final ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
    private final Vertx vertx = Vertx.vertx();
    private final String APP_NAME = "TLDBProcessChainTest";
    private final String DATASPACE = "default";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);

    private DbConfig dbConfig;
    private TLDBDelegator delegator;
    private TLDBProcessorChainRxBase clientRx;
    private TLDatabaseRx internalTLDB = spy(new TLDatabaseRxPositiveTestImp());
    private DnpContextRx dnpContext = spy(DnpContextRx.class);
    private MemcachedClientRx memcachedClient = Mockito.mock(MemcachedClientRx.class);
    private TLCustomizationCache tlCustomizationCache;
    private AtomicReference<PipelineRequestContextPack> contextPack = new AtomicReference<>();
    private ContextLogger contextLogger = DnpLoggerFactory.builder().createLogger("default");
    private SolutionClient solutionClient = spy(SolutionClient.class);
    private EventHeaders eventHeaders = mock(EventHeaders.class);
    private ConfigurationClient configurationClient = Mockito.mock(ConfigurationClient.class);
    private static MetricClient metric;
    private static Timer timer;
    private static InstanceCacheClient cacheClient = mock(InstanceCacheClient.class);
    private static ContextCache cache = mock(ContextCache.class);
    S3ClientRxImpl s3ClientRx;

    @Before
    public void before() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new Jdk8Module());

        String readResultAsJson = mapper.writeValueAsString(MOCKING_READ_RESULT);
        when(memcachedClient.get(any(String.class))).thenReturn(Maybe.just(readResultAsJson));
        dbConfig = DbConfig.builder()
                .setAppName(APP_NAME)
                .setDataspace(DATASPACE)
                .setDbName(DB_NAME)
                .build();
        ModuleContext moduleContext = ModuleContext.builder().build();
        delegator = TLDBDelegator.builder()
                .withVertx(vertx)
                .withDbName(dbConfig.getDbName())
                .withAppName(dbConfig.getAppName())
                .withDataspace(dbConfig.getDataspace())
                .withContextLogger(contextLogger)
                .withModuleContext(moduleContext)
                .build();
        delegator = spy(delegator);
        Whitebox.setInternalState(delegator, "internalDatabase", internalTLDB);
        clientRx = new TLDBProcessorChainRxBase(delegator);
        Whitebox.setInternalState(clientRx, "dnpContext", dnpContext);
        Whitebox.setInternalState(clientRx, "moduleContext", moduleContext);
        clientRx = spy(clientRx);
        doReturn(mock(TLAuthzTokenClient.class)).when(clientRx).getTokenClient();
        doNothing().when(delegator).recordRequestCount(any(TLDBMetricRegistry.TLDBMetricsEnum.class));
        doNothing().when(delegator).recordTimerMetricData(any(TLDBMetricRegistry.TLDBMetricsEnum.class),any(Timer.Sample.class));
        doReturn(spy(TransportClientRx.class)).when(dnpContext).transport();
        doReturn(spy(Headers.class)).when(dnpContext).headers();
        when(dnpContext.transport().events()).thenReturn(spy(EventClientRx.class));
        when(dnpContext.transport().messages()).thenReturn(spy(MessageClientRx.class));
        when(dnpContext.headers().event()).thenReturn(eventHeaders);
        when(dnpContext.log()).thenReturn(logger);

        when(configurationClient.getValue("workflowEnabled", true, Boolean.class)).thenReturn(true);
        when(configurationClient.getValue("maxPayloadSizeInKb", DEFAULT_MAX_PAYLOAD_SIZE_KB, Long.class))
                .thenReturn(DEFAULT_MAX_PAYLOAD_SIZE_KB);
        when(configurationClient.getValue("warnPayloadSizeInKb", DEFAULT_WARN_PAYLOAD_SIZE_KB, Long.class))
                .thenReturn(DEFAULT_WARN_PAYLOAD_SIZE_KB);
        when(configurationClient.getValue("maxDeleteBatchSize", DEFAULT_DELETE_MANY_LIMIT, Integer.class))
                .thenReturn(DEFAULT_DELETE_MANY_LIMIT);
        when(dnpContext.configuration()).thenReturn(configurationClient);

        clientRx.initProcessorChain();
        doAnswer(invocationOnMock -> {
            contextPack.getAndSet((invocationOnMock.getArgument(0)));
            return Single.just(invocationOnMock.getArgument(0));
        }).when(clientRx).publishFactMessage(any(PipelineRequestContextPack.class));

        TestUtils.setupMicrometerMetrics();

        doReturn(solutionClient).when(dnpContext).solution();
        doReturn("solutionId").when(solutionClient).id();
        mockRedisClient();

        metric = spy(MetricClient.class);
        when(dnpContext.metric()).thenReturn(metric);
        MockClock clock = new MockClock();
        MeterRegistry registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        timer = Timer.builder("temp").register(registry);
        when(metric.timer(any(), isA(String.class))).thenReturn(timer);

        when(dnpContext.instanceCache()).thenReturn(cacheClient);
        when(cacheClient.createCache()).thenReturn(cache);
        when(cacheClient.getCache()).thenReturn(cache);
        doNothing().when(cache).put(any(), any());

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        String baseSchema = ResourceUtils.loadResource("schemas/tldb/wv:dnp-user-schema:v1.json");
        PowerMockito.doReturn(Single.just(baseSchema))
                .when(SubTypeUtils.class, "getSchema", anyString(), anyInt(), any());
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

    public WriteContext mockWriteContext() {
        WriteContext writeContext = new WriteContext();
        Whitebox.setInternalState(writeContext, "skipVerChk", false);
        Whitebox.setInternalState(writeContext, "contextLogger", logger);
        return writeContext;
    }

    private void mockTLCustomizationCache(
            Map<Triple<String, String, String>, TLCustomizationCache.Customization> customizationMap) {
        tlCustomizationCache = mock(TLCustomizationCache.class);
        Whitebox.setInternalState(clientRx, "tlCustomizationCache", tlCustomizationCache);
        doReturn(Single.just(customizationMap))
                .when(tlCustomizationCache).getCustomizationFromRedisWithSubType(anyString(), anyList(),
                any(TLRedisClient.class),
                any(ContextLogger.class), anyBoolean());
    }

    private void mockRedisClient() {
        RedisClient redisClient = mock(RedisClient.class);
        TLRedisClient tlRedisClient = mock(TLRedisClient.class);
        doReturn(Single.just(tlRedisClient))
                .when(redisClient).init();
        Whitebox.setInternalState(clientRx, "redisClient", redisClient);
        when(redisClient.rxGetHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_BASE_WORKFLOW_DATA_HASH),
                anyString())).thenReturn(Single.just(TLDBTestUtils.baseWorkflowBlob()));
        when(redisClient.rxGetHashFieldValue(eq(WorldviewWorkflowHelper.REDIS_SUB_WORKFLOW_DATA_HASH),
                anyString())).thenReturn(Single.just(TLDBTestUtils.subWorkflowBlob()));
    }

    private void mockGetFromTLDB(List<String> docsFromDb){
        ReadResult.Builder builder = ReadResult.builder();
        for (String doc : docsFromDb) {
            VPackSlice vPackSlice = VPackUtils.fromJson(doc);
            builder.addDocument(vPackSlice);
        }
        ReadResult readResult = builder.build();
        doReturn(Single.just(readResult)).when(internalTLDB).getMany(any(), any());
    }

    private void mockBatchWriteResult(com.tracelink.wv.client.result.WriteResult writeResult) {
        WorldviewBatchWriteResult.Builder builder = WorldviewBatchWriteResult.builder();
        for (WriteResultEntry entry : writeResult.getDocuments()) {
            builder.addDocument(entry);
        }
        TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT = builder.build();
    }

    @Test
    public void insertOneProcessorChainTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("contextualOwner").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        String ext_schema = ResourceUtils.loadResource("schemas/tldb/wv:dnp-user-schema:v1.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.TLDB);
        customization.setSchemaRegistryInfo(clientSchemaManager.toRegistryInfoList(List.of(ext_schema)).get().get(0));
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, null), customization);
        mockTLCustomizationCache(map);

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1.json");
        data = data.replaceFirst("\"id\": \"xxx1\",", "");
        WriteResult writeResult = clientRx.insertOne(data, mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext = pipelineRequestContextList.get(0);
        assertEquals(1, pipelineRequestContextList.size());

        String id = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId, "contextualOwner");

        assertEquals(businessRuleValidatorManager, pipelineRequestContext.getRuleValidatorManager());
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getPayloadFromStore());
        assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.CREATE);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                pipelineRequestContext.getPayloadFromRequest());
        assertEquals(pipelineRequestContext.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext.getObjectSchemaName(), "wv:dnp-user-schema");
        assertEquals(pipelineRequestContext.getObjectSchemaVersion(), 1);
        assertEquals(pipelineRequestContext.getObjectId(), id);
        assertEquals(pipelineRequestContext.getReasonForChange(), "");
        assertEquals(pipelineRequestContext.getOnBehalfOfApplication(), "");
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getObjectFromStore());
    }

    /**
     * Tests insertOne to validate a subType positive case where subType field is present in request payload and also
     * exist in corresponding requested schema.
     *
     * @throws Exception : Throws {@link Exception} in case of any error during execution of test.
     */
    @Test
    public void insertOneProcessorChain_validateSubType_positiveTest_1() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("contextualOwner").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);
        mockGetSchema("wv:dnp-user-schema_with-subType:v1");
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        String ext_schema = ResourceUtils.loadResource("schemas/tldb/wv:dnp-user-schema_with-subType:v1.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.TLDB);
        customization.setSchemaRegistryInfo(clientSchemaManager.toRegistryInfoList(List.of(ext_schema)).get().get(0));
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, "testSubType"), customization);
        mockTLCustomizationCache(map);

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1_with-sub-type.json");
        data = data.replaceFirst("\"id\": \"xxx1\",", "");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.doReturn(Single.just(ext_schema))
                .when(SubTypeUtils.class, "getSchema", anyString(), anyInt(), any());
        WriteResult writeResult = clientRx.insertOne(data, mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext = pipelineRequestContextList.get(0);
        assertEquals(1, pipelineRequestContextList.size());

        String id = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId, "contextualOwner");

        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getPayloadFromStore());
        assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.CREATE);
    }

    /**
     * Tests insertOne to validate a subType positive case where subType field is blank in request payload but
     * doesn't exist in corresponding requested schema
     *
     * @throws Exception : Throws {@link Exception} in case of any error during execution of test.
     */
    @Test
    public void insertOneProcessorChain_validateSubType_positiveTest_2() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("contextualOwner").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        String ext_schema = ResourceUtils.loadResource("schemas/tldb/wv:dnp-user-schema:v1.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.TLDB);
        customization.setSchemaRegistryInfo(clientSchemaManager.toRegistryInfoList(List.of(ext_schema)).get().get(0));
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, ""), customization);
        mockTLCustomizationCache(map);

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1_with-blank-sub-type.json");
        data = data.replaceFirst("\"id\": \"xxx1\",", "");
        WriteResult writeResult = clientRx.insertOne(data, mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext = pipelineRequestContextList.get(0);
        assertEquals(1, pipelineRequestContextList.size());

        String id = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId, "contextualOwner");

        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getPayloadFromStore());
        assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.CREATE);
    }

    /**
     * Tests insertOne to validates subType negative case where subType field is present in request payload but
     * doesn't exist in corresponding requested schema.
     * {@link BadRequestException} is expected.
     *
     * @throws Throwable : Throws {@link Throwable} in case of any error during execution of test.
     */
    @Test(expected = BadRequestException.class)
    public void insertOneProcessorChain_validateSubType_negativeTest() throws Throwable {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("contextualOwner").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel_subType.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        String ext_schema = ResourceUtils.loadResource("schemas/tldb/wv:dnp-user-schema_st:v1.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.TLDB);
        customization.setSchemaRegistryInfo(clientSchemaManager.toRegistryInfoList(List.of(ext_schema)).get().get(0));
        map.put(new MutableTriple<>("solutionId", "wv:dnp-user-schema_st", null), customization);
        mockTLCustomizationCache(map);

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1_with-sub-type_negative.json");
        data = data.replaceFirst("\"id\": \"xxx2\",", "");
        try {
            WriteResult writeResult = clientRx.insertOne(data, mockWriteContext(), true).blockingGet();
        } catch(Exception e){
            throw e.getCause();
        }
    }

    /**
     * To mock the behavior of getting a schema
     *
     * @param schemaTobeLoaded : A string representing the name of the schema file to be
     *                         loaded (without the .json extension)
     */
    private void mockGetSchema(String schemaTobeLoaded) {
        TLDatabaseRxPositiveTestImp.MOCKING_GET_SCHEMA = ResourceUtils
                .loadResource("schemas/tldb/" + schemaTobeLoaded + ".json");
    }

    @Test
    public void insertManyProcessorChainTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("ownerId").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        String ext_schema = ResourceUtils.loadResource("schemas/tldb/wv:dnp-user-schema:v1.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.TLDB);
        customization.setSchemaRegistryInfo(clientSchemaManager.toRegistryInfoList(List.of(ext_schema)).get().get(0));
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, null), customization);
        map.put(new MutableTriple<>("solutionId", "dnp-user-schema", null), customization);
        mockTLCustomizationCache(map);

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1.json");
        data = data.replaceFirst("\"id\": \"xxx1\",", "");
        String data2 = data.replaceFirst("wv:dnp-user-schema", "dnp-user-schema");
        data2 = data2.replaceFirst("\"schemaVersion\": 1,", "\"schemaVersion\": 2,");
        WriteResult writeResult = clientRx.insertMany(List.of(data, data2), mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext1 = pipelineRequestContextList.get(0);
        PipelineRequestContext pipelineRequestContext2 = pipelineRequestContextList.get(1);
        assertEquals(2, pipelineRequestContextList.size());

        String id1 = pipelineRequestContext1.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId1 = pipelineRequestContext1.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId1, "ownerId");

        assertEquals(businessRuleValidatorManager, pipelineRequestContext1.getRuleValidatorManager());
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext1.getPayloadFromStore());
        assertEquals(pipelineRequestContext1.getAction(), FactGenerator.Action.CREATE);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                pipelineRequestContext1.getPayloadFromRequest());
        assertEquals(pipelineRequestContext1.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext1.getObjectSchemaName(), "dnp-user-schema");
        assertEquals(pipelineRequestContext1.getObjectSchemaVersion(), 2);
        assertEquals(pipelineRequestContext1.getObjectId(), id1);
        assertEquals(pipelineRequestContext1.getReasonForChange(), "");
        assertEquals(pipelineRequestContext1.getOnBehalfOfApplication(), APP_NAME);
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext1.getObjectFromStore());

        String id2 = pipelineRequestContext2.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId2 = pipelineRequestContext2.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId2, "ownerId");

        assertEquals(businessRuleValidatorManager, pipelineRequestContext2.getRuleValidatorManager());
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext2.getPayloadFromStore());
        assertEquals(pipelineRequestContext2.getAction(), FactGenerator.Action.CREATE);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                pipelineRequestContext2.getPayloadFromRequest());
        assertEquals(pipelineRequestContext2.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext2.getObjectSchemaName(), "wv:dnp-user-schema");
        assertEquals(pipelineRequestContext2.getObjectSchemaVersion(), 1);
        assertEquals(pipelineRequestContext2.getObjectId(), id2);
        assertEquals(pipelineRequestContext2.getReasonForChange(), "");
        assertEquals(pipelineRequestContext2.getOnBehalfOfApplication(), APP_NAME);
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext2.getObjectFromStore());
    }

    /**
     * Tests insertMany to validate a subType positive case where subType field is present in request payload and also
     * exist in corresponding requested schema.
     *
     * @throws Exception : Throws {@link Exception} in case of any error during execution of test.
     */
    @Test
    public void insertManyProcessorChain_validateSubType_positiveTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("ownerId").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_WRITE_RESULT);
        mockGetSchema("wv:dnp-user-schema_with-subType:v1");
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        String ext_schema = ResourceUtils.loadResource("schemas/tldb/wv:dnp-user-schema_with-subType:v1.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.TLDB);
        customization.setSchemaRegistryInfo(clientSchemaManager.toRegistryInfoList(List.of(ext_schema)).get().get(0));
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, "testSubType"), customization);
        //map.put(new MutableTriple<>("solutionId", "dnp-user-schema", "testSubType"), customization);
        mockTLCustomizationCache(map);

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1_with-sub-type.json");
        data = data.replaceFirst("\"id\": \"xxx1\",", "");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.doReturn(Single.just(ext_schema))
                .when(SubTypeUtils.class, "getSchema", anyString(), anyInt(), any());
        WriteResult writeResult = clientRx.insertMany(List.of(data), mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext1 = pipelineRequestContextList.get(0);
        assertEquals(1, pipelineRequestContextList.size());

        String id1 = pipelineRequestContext1.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId1 = pipelineRequestContext1.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId1, "ownerId");

        assertEquals(businessRuleValidatorManager, pipelineRequestContext1.getRuleValidatorManager());
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext1.getPayloadFromStore());
        assertEquals(pipelineRequestContext1.getAction(), FactGenerator.Action.CREATE);
    }

    /**
     * Tests insertMany to validates subType negative case where subType field is present in request payload but
     * doesn't exist in corresponding requested schema.
     * {@link BadRequestException} is expected.
     *
     * @throws Throwable : Throws {@link Throwable} in case of any error during execution of test.
     */
    @Test(expected = BadRequestException.class)
    public void insertManyProcessorChain_validateSubType_negativeTest() throws Throwable {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("ownerId").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        String ext_schema = ResourceUtils.loadResource("schemas/tldb/wv:dnp-user-schema:v1.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.TLDB);
        customization.setSchemaRegistryInfo(clientSchemaManager.toRegistryInfoList(List.of(ext_schema)).get().get(0));
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, null), customization);
        map.put(new MutableTriple<>("solutionId", "dnp-user-schema", null), customization);
        mockTLCustomizationCache(map);

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1_with-sub-type.json");
        data = data.replaceFirst("\"id\": \"xxx1\",", "");
        String data2 = data.replaceFirst("wv:dnp-user-schema", "dnp-user-schema");
        data2 = data2.replaceFirst("\"schemaVersion\": 1,", "\"schemaVersion\": 2,");
        try{
            WriteResult writeResult = clientRx.insertMany(List.of(data, data2), mockWriteContext(), true).blockingGet();
        } catch(Exception e) {
            throw e.getCause();
        }
    }

    /**
     * Tests saveOne without subType where requested and stored document don't have any subType.
     *
     * @throws Exception : Throws {@link Exception} in case of any error during execution of test.
     */
    @Test
    public void saveOneProcessorChain_withoutSubType_positiveTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("contextualOwner").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, null), customization);
        mockTLCustomizationCache(map);

        String response = ResourceUtils.loadResource("data/tldb/response/responseFromTLDB.json");
        mockGetFromTLDB(List.of(response));
        JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(response);
        JsonNode dataNode = ProcessChainUtils.convertToJsonNode(jsonNode.get("docSlice").get("data").asText());

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1.json");
        WriteResult writeResult = clientRx.saveOne(data, mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext = pipelineRequestContextList.get(0);

        String id = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId, "contextualOwner");

        assertEquals(1, pipelineRequestContextList.size());
        assertEquals(businessRuleValidatorManager, pipelineRequestContext.getRuleValidatorManager());
        assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.UPDATE);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(response)),
                pipelineRequestContext.getPayloadFromStore());
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                pipelineRequestContext.getPayloadFromRequest());
        assertEquals(pipelineRequestContext.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext.getObjectSchemaName(), "wv:dnp-user-schema");
        assertEquals(pipelineRequestContext.getObjectSchemaVersion(), 1);
        assertEquals(pipelineRequestContext.getObjectId(), id);
        assertEquals(pipelineRequestContext.getReasonForChange(), "");
        assertEquals(pipelineRequestContext.getOnBehalfOfApplication(), "");
        assertEquals(dataNode, pipelineRequestContext.getObjectFromStore());
    }

    /**
     * Tests saveOne with subType where requested and stored document are having same subType value, non-empty.
     *
     * @throws Exception : Throws {@link Exception} in case of any error during execution of test.
     */
    @Test
    public void saveOneProcessorChain_withSubType_positiveTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("contextualOwner").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, "testSubType"), customization);
        mockTLCustomizationCache(map);

        String response = ResourceUtils.loadResource("data/tldb/response/responseFromTLDB_withSubType.json");
        mockGetFromTLDB(List.of(response));
        JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(response);
        JsonNode dataNode = ProcessChainUtils.convertToJsonNode(jsonNode.get("docSlice").get("data").asText());

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1_with-sub-type.json");
        WriteResult writeResult = clientRx.saveOne(data, mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext = pipelineRequestContextList.get(0);

        String id = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId, "contextualOwner");

        assertEquals(1, pipelineRequestContextList.size());
        assertEquals(businessRuleValidatorManager, pipelineRequestContext.getRuleValidatorManager());
        assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.UPDATE);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(response)),
                pipelineRequestContext.getPayloadFromStore());
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                pipelineRequestContext.getPayloadFromRequest());
        assertEquals(pipelineRequestContext.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext.getObjectSchemaName(), "wv:dnp-user-schema");
        assertEquals(pipelineRequestContext.getObjectSchemaVersion(), 1);
        assertEquals(pipelineRequestContext.getObjectId(), id);
        assertEquals(pipelineRequestContext.getReasonForChange(), "");
        assertEquals(pipelineRequestContext.getOnBehalfOfApplication(), "");
        assertEquals(dataNode, pipelineRequestContext.getObjectFromStore());
    }

    /**
     * Tests saveOne with subType where requested and stored document are having same subType value, empty.
     *
     * @throws Exception : Throws {@link Exception} in case of any error during execution of test.
     */
    @Test
    public void saveOneProcessorChain_withBlankSubType_positiveTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("contextualOwner").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, ""), customization);
        mockTLCustomizationCache(map);

        String response = ResourceUtils.loadResource("data/tldb/response/responseFromTLDB_withBlankSubType.json");
        mockGetFromTLDB(List.of(response));
        JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(response);
        JsonNode dataNode = ProcessChainUtils.convertToJsonNode(jsonNode.get("docSlice").get("data").asText());

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1_with-blank-sub-type.json");
        WriteResult writeResult = clientRx.saveOne(data, mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext = pipelineRequestContextList.get(0);

        String id = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId, "contextualOwner");

        assertEquals(1, pipelineRequestContextList.size());
        assertEquals(businessRuleValidatorManager, pipelineRequestContext.getRuleValidatorManager());
        assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.UPDATE);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(response)),
                pipelineRequestContext.getPayloadFromStore());
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                pipelineRequestContext.getPayloadFromRequest());
        assertEquals(pipelineRequestContext.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext.getObjectSchemaName(), "wv:dnp-user-schema");
        assertEquals(pipelineRequestContext.getObjectSchemaVersion(), 1);
        assertEquals(pipelineRequestContext.getObjectId(), id);
        assertEquals(pipelineRequestContext.getReasonForChange(), "");
        assertEquals(pipelineRequestContext.getOnBehalfOfApplication(), "");
        assertEquals(dataNode, pipelineRequestContext.getObjectFromStore());
    }

    /**
     * Tests saveOne where requested document is not having subType field and
     * TLDB stored document is having subType as null
     *
     * @throws Exception : Throws {@link Exception} in case of any error during execution of test.
     */
    @Test
    public void saveOneProcessorChain_withNullSubTypeInTLdbAndWithoutSubTypeInReq_positiveTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("contextualOwner").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, null), customization);
        mockTLCustomizationCache(map);

        String response = ResourceUtils.loadResource("data/tldb/response/responseFromTLDB_withNullSubType.json");
        mockGetFromTLDB(List.of(response));
        JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(response);
        JsonNode dataNode = ProcessChainUtils.convertToJsonNode(jsonNode.get("docSlice").get("data").asText());

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1_without-sub-type.json");
        WriteResult writeResult = clientRx.saveOne(data, mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext = pipelineRequestContextList.get(0);

        String id = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId, "contextualOwner");

        assertEquals(1, pipelineRequestContextList.size());
        assertEquals(businessRuleValidatorManager, pipelineRequestContext.getRuleValidatorManager());
        assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.UPDATE);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(response)),
                pipelineRequestContext.getPayloadFromStore());
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                pipelineRequestContext.getPayloadFromRequest());
        assertEquals(pipelineRequestContext.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext.getObjectSchemaName(), "wv:dnp-user-schema");
        assertEquals(pipelineRequestContext.getObjectSchemaVersion(), 1);
        assertEquals(pipelineRequestContext.getObjectId(), id);
        assertEquals(pipelineRequestContext.getReasonForChange(), "");
        assertEquals(pipelineRequestContext.getOnBehalfOfApplication(), "");
        assertEquals(dataNode, pipelineRequestContext.getObjectFromStore());
    }

    /**
     * Tests saveOne with subType where requested and stored document are not having same subType value.
     * It expects to throw a BadRequestException.
     *
     * @throws Throwable : Throws {@link BadRequestException}
     */
    @Test(expected = BadRequestException.class)
    public void saveOneProcessorChain_withSubType_negativeTest() throws Throwable {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("contextualOwner").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, null), customization);
        mockTLCustomizationCache(map);

        String response = ResourceUtils.loadResource("data/tldb/response/responseFromTLDB.json");
        mockGetFromTLDB(List.of(response));
        JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(response);
        JsonNode dataNode = ProcessChainUtils.convertToJsonNode(jsonNode.get("docSlice").get("data").asText());

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1_with-sub-type.json");
        try {
            clientRx.saveOne(data, mockWriteContext(), true).blockingGet();
        } catch (Exception e) {
            throw e.getCause();
        }
    }

    @Test
    public void saveManyProcessorChainTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("owner").when(eventHeaders).ownerId();
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, null), customization);
        map.put(new MutableTriple<>("solutionId", "dnp-user-schema", null), customization);
        mockTLCustomizationCache(map);

        String response = ResourceUtils.loadResource("data/tldb/response/responseFromTLDB.json");
        mockGetFromTLDB(List.of(response));
        JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(response);
        JsonNode dataNode = ProcessChainUtils.convertToJsonNode(jsonNode.get("docSlice").get("data").asText());

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1.json");
        String data2 = ResourceUtils.loadResource("data/tldb/dnp-user-v1.json");
        data2 = data2.replaceFirst("\"id\": \"xxx1\",", "");
        data2 = data2.replaceFirst("wv:dnp-user-schema", "dnp-user-schema");
        data2 = data2.replaceFirst("\"schemaVersion\": 1,", "\"schemaVersion\": 2,");
        WriteResult writeResult = clientRx.saveMany(List.of(data, data2), mockWriteContext(), true).blockingGet();
        assertTargetWriteBatchResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext1 = null;
        PipelineRequestContext pipelineRequestContext2 = null;
        if(pipelineRequestContextList.get(0).getAction().equals(FactGenerator.Action.UPDATE)){
            pipelineRequestContext1=pipelineRequestContextList.get(0);
            pipelineRequestContext2=pipelineRequestContextList.get(1);
        }else{
            pipelineRequestContext1=pipelineRequestContextList.get(1);
            pipelineRequestContext2=pipelineRequestContextList.get(0);
        }
        assertEquals(2, pipelineRequestContextList.size());

        String id1 = pipelineRequestContext1.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId1 = pipelineRequestContext1.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId1, "owner");

        assertEquals(businessRuleValidatorManager, pipelineRequestContext1.getRuleValidatorManager());
        assertEquals(pipelineRequestContext1.getAction(), FactGenerator.Action.UPDATE);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                pipelineRequestContext1.getPayloadFromRequest());
        assertEquals(dataNode, pipelineRequestContext1.getObjectFromStore());
        assertEquals(pipelineRequestContext1.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext1.getObjectSchemaName(), "wv:dnp-user-schema");
        assertEquals(pipelineRequestContext1.getObjectSchemaVersion(), 1);
        assertEquals(pipelineRequestContext1.getObjectId(), id1);
        assertEquals(pipelineRequestContext1.getReasonForChange(), "");
        assertEquals(pipelineRequestContext1.getOnBehalfOfApplication(), APP_NAME);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(response)),
                pipelineRequestContext1.getPayloadFromStore());

        String id2 = pipelineRequestContext2.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId2 = pipelineRequestContext2.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId2, "owner");

        assertEquals(businessRuleValidatorManager, pipelineRequestContext2.getRuleValidatorManager());
        assertEquals(pipelineRequestContext2.getAction(), FactGenerator.Action.CREATE);
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext2.getPayloadFromStore());
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                pipelineRequestContext2.getPayloadFromRequest());
        assertEquals(pipelineRequestContext2.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext2.getObjectSchemaName(), "dnp-user-schema");
        assertEquals(pipelineRequestContext2.getObjectSchemaVersion(), 2);
        assertEquals(pipelineRequestContext2.getObjectId(), id2);
        assertEquals(pipelineRequestContext2.getReasonForChange(), "");
        assertEquals(pipelineRequestContext2.getOnBehalfOfApplication(), APP_NAME);
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext2.getObjectFromStore());
    }

    @Test
    public void deleteProcessorChainTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("owner").when(eventHeaders).ownerId();
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        var customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, null), customization);
        var customization2 = new TLCustomizationCache.Customization();
        customization2.setBaseSchema(true);
        map.put(new MutableTriple<>("solutionId", "dnp-user-schema", null), customization2);
        mockTLCustomizationCache(map);

        String response = ResourceUtils.loadResource("data/tldb/response/responseFromTLDB.json");
        mockGetFromTLDB(List.of(response));
        JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(response);
        JsonNode dataNode = ProcessChainUtils.convertToJsonNode(jsonNode.get("docSlice").get("data").asText());

        String primaryKey1 = TLDBTestUtils.DNP_USER_SCHEMA_ID + "#xxx1";
        String primaryKey2 = "dnp-user-schema#xxx1";
        DeleteResult deleteResult =
                clientRx.deleteMany(List.of(primaryKey1, primaryKey2), mockWriteContext()).blockingGet();
        assertTargetDeleteBatchResult(deleteResult, TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext = pipelineRequestContextList.get(0);

        assertEquals(1, pipelineRequestContextList.size());
        assertEquals(businessRuleValidatorManager, pipelineRequestContext.getRuleValidatorManager());
        assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.DELETE);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(response)),
                pipelineRequestContext.getPayloadFromStore());
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getPayloadFromRequest());
        assertEquals(pipelineRequestContext.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext.getObjectSchemaName(), "wv:dnp-user-schema");
        assertEquals(pipelineRequestContext.getObjectSchemaVersion(), 1);
        assertEquals(pipelineRequestContext.getObjectId(), "xxx1");
        assertEquals(pipelineRequestContext.getReasonForChange(), "");
        assertEquals(pipelineRequestContext.getOnBehalfOfApplication(), APP_NAME);
        assertEquals(dataNode, pipelineRequestContext.getObjectFromStore());
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getObjectFromRequest());
    }

    @Test
    public void batchProcessorChainTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("owner").when(eventHeaders).ownerId();
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, null), customization);
        map.put(new MutableTriple<>("solutionId", "dnp-user-schema", null), customization);
        map.put(new MutableTriple<>("solutionId", "dnp-user-schema-1", null), customization);
        mockTLCustomizationCache(map);

        String response = ResourceUtils.loadResource("data/tldb/response/responseFromTLDB.json");
        mockGetFromTLDB(List.of(response));
        JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(response);
        JsonNode dataNode = ProcessChainUtils.convertToJsonNode(jsonNode.get("docSlice").get("data").asText());

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1.json");
        String data2 = data.replaceFirst("wv:dnp-user-schema", "dnp-user-schema");
        data2 = data2.replaceFirst("\"id\": \"xxx1\",", "");
        String data3 = "dnp-user-schema-1#xxx1";
        WriteBatch writeBatch = new WriteBatchImpl(logger);
        writeBatch.save(data);
        writeBatch.create(data2);
        writeBatch.delete(data3);
        BatchWriteResult batchWriteResult = clientRx.batchWrite(writeBatch, mockWriteContext(), true).blockingGet();

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        assertEquals(3, pipelineRequestContextList.size());

        for (PipelineRequestContext pipelineRequestContext : pipelineRequestContextList) {
            if (pipelineRequestContext.getAction().equals(FactGenerator.Action.UPDATE)) {
                assertEquals(businessRuleValidatorManager, pipelineRequestContext.getRuleValidatorManager());
                assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.UPDATE);
                assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(response)),
                        pipelineRequestContext.getPayloadFromStore());
                assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                        pipelineRequestContext.getPayloadFromRequest());
                assertEquals(pipelineRequestContext.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
                assertEquals(pipelineRequestContext.getObjectSchemaName(), "wv:dnp-user-schema");
                assertEquals(pipelineRequestContext.getObjectSchemaVersion(), 1);
                assertEquals(pipelineRequestContext.getObjectId(), "xxx1");
                assertEquals(pipelineRequestContext.getReasonForChange(), "");
                assertEquals(pipelineRequestContext.getOnBehalfOfApplication(), APP_NAME);
                assertEquals(dataNode, pipelineRequestContext.getObjectFromStore());
            } else if (pipelineRequestContext.getAction().equals(FactGenerator.Action.CREATE)) {
                String id = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.ID).asText();
                String ownerId = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
                assertEquals(ownerId, "owner");

                assertEquals(businessRuleValidatorManager, pipelineRequestContext.getRuleValidatorManager());
                assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getPayloadFromStore());
                assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.CREATE);
                assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data2)),
                        pipelineRequestContext.getPayloadFromRequest());
                assertEquals(pipelineRequestContext.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
                assertEquals(pipelineRequestContext.getObjectSchemaName(), "dnp-user-schema");
                assertEquals(pipelineRequestContext.getObjectSchemaVersion(), 1);
                assertEquals(pipelineRequestContext.getObjectId(), id);
                assertEquals(pipelineRequestContext.getReasonForChange(), "");
                assertEquals(pipelineRequestContext.getOnBehalfOfApplication(), APP_NAME);
                assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getObjectFromStore());
            } else {
                assertEquals(businessRuleValidatorManager, pipelineRequestContext.getRuleValidatorManager());
                assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getPayloadFromStore());
                assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.DELETE);
                assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getPayloadFromRequest());
                assertEquals(pipelineRequestContext.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
                assertEquals(pipelineRequestContext.getObjectSchemaName(), "dnp-user-schema-1");
                assertEquals(pipelineRequestContext.getObjectSchemaVersion(), 0);
                assertEquals(pipelineRequestContext.getObjectId(), "xxx1");
                assertEquals(pipelineRequestContext.getReasonForChange(), "");
                assertEquals(pipelineRequestContext.getOnBehalfOfApplication(), APP_NAME);
                assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getObjectFromRequest());
                assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getObjectFromStore());
            }
        }
    }

    @Test
    public void missingIdTest() throws Exception {
        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1.json");
        JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(data);
        String id = ProcessChainUtils.extractId(jsonNode);
        assertNotNull(id);
        assertEquals(id, "xxx1");

        ObjectNode objectNode = (ObjectNode) jsonNode;
        objectNode.remove("id");
        id = ProcessChainUtils.extractId(objectNode);
        assertNotNull(id);
        assertNotEquals(id, "xxx1");
    }

    @Test
    public void missingSchemaIdTest() throws Exception {
        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1.json");
        JsonNode jsonNode = ProcessChainUtils.convertToJsonNode(data);
        String schemaId = ProcessChainUtils.extractSchemaId(jsonNode);
        assertNotNull(schemaId);
        assertEquals(schemaId, "wv:dnp-user-schema");

        ObjectNode objectNode = (ObjectNode) jsonNode;
        objectNode.remove("schemaId");
        schemaId = ProcessChainUtils.extractSchemaId(objectNode);
        assertNull(schemaId);
    }

    @Test
    public void insertOneWithMissingIdTest() throws Exception {
        doReturn("contextualOwner").when(eventHeaders).contextualOwner();
        doReturn("contextualOwner").when(eventHeaders).ownerId();
        mockBatchWriteResult(TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);
        String dataModel = ResourceUtils.loadResource("data/tldb/response/dataModel.json");
        String businessRule = ResourceUtils.loadResource("data/tldb/businessRule/businessRules.json");
        String ext_schema = ResourceUtils.loadResource("schemas/tldb/wv:dnp-user-schema:v1.json");
        Map<Triple<String, String, String>, TLCustomizationCache.Customization> map = new HashedMap<>();
        TLCustomizationCache.Customization customization = new TLCustomizationCache.Customization();
        BusinessRuleValidatorManager businessRuleValidatorManager
                = new BusinessRuleValidatorManager(businessRule, contextLogger);
        customization.setBusinessRuleValidatorManager(businessRuleValidatorManager);
        customization.setModel(dataModel);
        customization.setBaseSchema(true);
        ClientSchemaManager clientSchemaManager = new ClientSchemaManager(SchemaType.TLDB);
        customization.setSchemaRegistryInfo(clientSchemaManager.toRegistryInfoList(List.of(ext_schema)).get().get(0));
        map.put(new MutableTriple<>("solutionId", TLDBTestUtils.DNP_USER_SCHEMA_ID, null), customization);
        mockTLCustomizationCache(map);

        String data = ResourceUtils.loadResource("data/tldb/dnp-user-v1.json");
        data = data.replaceFirst(  "\"id\": \"xxx1\",", "");
        WriteResult writeResult = clientRx.insertOne(data, mockWriteContext(), true).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_WRITE_RESULT);

        List<PipelineRequestContext> pipelineRequestContextList = contextPack.get().getPipelineRequestContextList();
        PipelineRequestContext pipelineRequestContext = pipelineRequestContextList.get(0);
        assertEquals(1, pipelineRequestContextList.size());

        String id = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.ID).asText();
        String ownerId = pipelineRequestContext.getObjectFromRequest().get(JsonAttributes.OWNER_ID).asText();
        assertEquals(ownerId, "contextualOwner");

        assertEquals(businessRuleValidatorManager, pipelineRequestContext.getRuleValidatorManager());
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getPayloadFromStore());
        assertEquals(pipelineRequestContext.getAction(), FactGenerator.Action.CREATE);
        assertEquals(ProcessChainUtils.getDataNode(ProcessChainUtils.convertToJsonNode(data)),
                pipelineRequestContext.getPayloadFromRequest());
        assertEquals(pipelineRequestContext.getDataModel(), ProcessChainUtils.convertToJsonNode(dataModel));
        assertEquals(pipelineRequestContext.getObjectSchemaName(), "wv:dnp-user-schema");
        assertEquals(pipelineRequestContext.getObjectSchemaVersion(), 1);
        assertEquals(pipelineRequestContext.getObjectId(), id);
        assertEquals(pipelineRequestContext.getReasonForChange(), "");
        assertEquals(pipelineRequestContext.getOnBehalfOfApplication(), "");
        assertEquals(ProcessChainUtils.createEmptyNode(), pipelineRequestContext.getObjectFromStore());
    }
}
