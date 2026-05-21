package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.query.FilteringCriteria;
import com.tracelink.dnp.api.context.worldview.custompersister.query.TranslationMetadata;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.pipeline.context.ExtensiblePipelineContext;
import com.tracelink.dnp.sdk.context.worldview.pipeline.processor.AccessControlProcessor;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ExtensibleClientRxImplTest {

    private static final String EXPECTED_TYPE = "default-type";
    private static final String SOLUTION_ID = "solution-1";
    private static final String DOCUMENT_ID = "extensible-doc-1";

    private TestExtensibleClientRxImpl client;
    private DnpContextRx dnpContextRx;
    private CustomPersister persister;
    private WriteContext writeContext;
    private ReadContext readContext;
    private DnpHeaderData dnpHeaderData;
    private ClientSchemaManager clientSchemaManager;
    private WvAccessControls wvAccessControls;

    @Before
    public void setUp() throws Exception {
        dnpContextRx = Mockito.mock(DnpContextRx.class);
        WorldviewClientRx worldviewClientRx = Mockito.mock(WorldviewClientRx.class);
        ContextLogger contextLogger = Mockito.mock(ContextLogger.class);
        SolutionClient solutionClient = Mockito.mock(SolutionClient.class);
        TransportClientRx transportClientRx = Mockito.mock(TransportClientRx.class);
        EventClientRx eventClientRx = Mockito.mock(EventClientRx.class);
        dnpHeaderData = Mockito.mock(DnpHeaderData.class);
        clientSchemaManager = Mockito.mock(ClientSchemaManager.class);
        wvAccessControls = Mockito.mock(WvAccessControls.class);
        WorldviewMetricRegistry worldviewMetricRegistry = Mockito.mock(WorldviewMetricRegistry.class);
        RedisClient redisClient = Mockito.mock(RedisClient.class);
        TLAuthzTokenClient tokenClient = Mockito.mock(TLAuthzTokenClient.class);
        persister = Mockito.mock(CustomPersister.class);

        writeContext = Mockito.mock(WriteContext.class);
        readContext = Mockito.mock(ReadContext.class);

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(dnpContextRx.worldview()).thenReturn(worldviewClientRx);
        Mockito.when(dnpContextRx.solution()).thenReturn(solutionClient);
        Mockito.when(solutionClient.id()).thenReturn(SOLUTION_ID);
        Mockito.when(dnpContextRx.transport()).thenReturn(transportClientRx);
        Mockito.when(transportClientRx.events()).thenReturn(eventClientRx);
        Mockito.when(dnpHeaderData.getOwnerId()).thenReturn("owner-1");
        Mockito.when(dnpHeaderData.getContextualOwner()).thenReturn("owner-1");
        Mockito.when(dnpHeaderData.getAppName()).thenReturn("");
        Mockito.when(dnpHeaderData.getDataSpace()).thenReturn("");
        Mockito.when(dnpHeaderData.getProcessNetworkId()).thenReturn("");
        Mockito.when(wvAccessControls.getTokenClient()).thenReturn(tokenClient);
        Mockito.when(tokenClient.getUserId()).thenReturn("user-1");
        Mockito.when(tokenClient.getAgentId()).thenReturn("agent-1");
        Mockito.when(wvAccessControls.hasAccess(Mockito.anyString(), Mockito.anyMap(), Mockito.same(dnpHeaderData),
                        Mockito.anyBoolean(), Mockito.same(clientSchemaManager), Mockito.anyBoolean(),
                        Mockito.eq(SOLUTION_ID)))
                .thenReturn(true);

        TestExtensibleClientRxImpl realClient =
                new TestExtensibleClientRxImpl(contextLogger,
                        dnpContextRx,
                        persister,
                        EXPECTED_TYPE,
                        dnpHeaderData,
                        clientSchemaManager,
                        wvAccessControls,
                        worldviewMetricRegistry,
                        redisClient,
                        solutionClient);
        Mockito.when(worldviewClientRx.extensible(EXPECTED_TYPE)).thenReturn(realClient);
        client = (TestExtensibleClientRxImpl) dnpContextRx.worldview().extensible(EXPECTED_TYPE);
    }

    @Test
    public void shouldDispatchUpsertToInvokerByType() {
        String payload = "{\"id\":\"extensible-doc-1\","
                + "\"schemaId\":\"masterSchema\","
                + "\"schemaVersion\":1,"
                + "\"objectType\":\"Test-application-177825485665766:TestObjectType177825486723324\","
                + "\"data\":{"
                + "\"TestAttribute177825486377571\":\"extensible test document\","
                + "\"TestAttribute177825486034829\":true"
                + "}}";
        WriteResult result = Mockito.mock(WriteResult.class);
        Mockito.when(persister.putObject(dnpContextRx, payload, writeContext)).thenReturn(Single.just(result));
        client.setBypassPipeline(true);

        client.upsert(payload, writeContext)
                .test()
                .assertValue(result)
                .assertNoErrors();

        Mockito.verify(persister).putObject(dnpContextRx, payload, writeContext);
    }

    /**
     * Covers the search dispatch use case for a registered custom persister
     * type.
     */
    @Test
    public void shouldDispatchSearchToInvokerByType() {
        ReadResult result = Mockito.mock(ReadResult.class);
        Query query = Mockito.mock(Query.class);
        ArgumentCaptor<TranslationMetadata> translationMetadataCaptor =
                ArgumentCaptor.forClass(TranslationMetadata.class);
        ArgumentCaptor<FilteringCriteria> filteringCriteriaCaptor =
                ArgumentCaptor.forClass(FilteringCriteria.class);

        Mockito.when(persister.search(Mockito.same(dnpContextRx), Mockito.same(query),
                        translationMetadataCaptor.capture(), filteringCriteriaCaptor.capture(), Mockito.same(readContext)))
                .thenReturn(Single.just(result));

        client.search(query, readContext)
                .test()
                .assertValue(result)
                .assertNoErrors();

        Mockito.verify(persister).search(Mockito.same(dnpContextRx), Mockito.same(query),
                Mockito.any(TranslationMetadata.class), Mockito.any(FilteringCriteria.class), Mockito.same(readContext));
        assertThat(translationMetadataCaptor.getValue(), is(instanceOf(TranslationMetadata.class)));
        assertThat(filteringCriteriaCaptor.getValue(), is(instanceOf(FilteringCriteria.class)));
        assertThat(translationMetadataCaptor.getValue().values().isEmpty(), is(true));
        assertThat(filteringCriteriaCaptor.getValue().values().isEmpty(), is(true));

        translationMetadataCaptor.getValue().values().put("language", "de");
        filteringCriteriaCaptor.getValue().values().put("status", "ARCHIVED");

        assertThat(translationMetadataCaptor.getValue().values().get("language"), is("de"));
        assertThat(filteringCriteriaCaptor.getValue().values().get("status"), is("ARCHIVED"));
    }

    /**
     * Covers the get dispatch use case for a registered custom persister type.
     */
    @Test
    public void shouldDispatchGetToInvokerByType() {
        ReadResult result = Mockito.mock(ReadResult.class);
        Mockito.when(persister.getObject(dnpContextRx, "id-1", readContext)).thenReturn(Single.just(result));

        client.get("id-1", readContext)
                .test()
                .assertValue(result)
                .assertNoErrors();

        Mockito.verify(persister).getObject(dnpContextRx, "id-1", readContext);
    }

    @Test
    public void testPreparePipelineContextPopulatesExpectedFieldsForCreate() {
        String payload = "{\"id\":\"extensible-doc-1\",\"name\":\"extensible test document\"}";
        JsonObject requestObject = JsonObject.fromJson(payload).get();

        ExtensiblePipelineContext context = client.callPreparePipelineContext(
                DOCUMENT_ID,
                requestObject,
                FactGenerator.Action.CREATE,
                writeContext
        ).blockingGet();

        assertEquals(DOCUMENT_ID, context.getObjectId());
        assertEquals(FactGenerator.Action.CREATE, context.getAction());
        assertFalse(context.isUpdate());
        assertNull(context.getSubType());
        assertEquals(SOLUTION_ID, context.getSolutionId());
        assertSame(writeContext, context.getWriteContext());
        assertEquals("", context.getReasonForChange());
        assertEquals("", context.getOnBehalfOfApplication());
        assertEquals("extensible test document", context.getObjectFromRequest().get("name").asText());
        assertNull(context.getPayloadFromRequest());
    }

    @Test
    public void testProcessPipelineRequestWithNoSubType() {
        String payload = "{\"id\":\"extensible-doc-1\",\"name\":\"extensible test document\"}";
        JsonObject requestObject = JsonObject.fromJson(payload).get();
        ExtensiblePipelineContext context = client.callPreparePipelineContext(
                DOCUMENT_ID,
                requestObject,
                FactGenerator.Action.CREATE,
                writeContext
        ).blockingGet();

        PipelineRequestContextPack pack = client.callProcessPipelineRequest(context).blockingGet();

        assertNotNull(pack);
        assertSame(context, pack.getPipelineRequestContextList().getFirst());
        assertNull(context.getSubType());
        assertNull(context.getPayloadFromRequest());
        assertEquals(10, context.getExecutedProcessors().size());
    }

    @Test
    public void testProcessPipelineRequestRunsDataValidationProcessorWithLoadedSchema() throws Exception {
        ContextLogger contextLogger = Mockito.mock(ContextLogger.class);
        SolutionClient solutionClient = Mockito.mock(SolutionClient.class);
        TransportClientRx transportClientRx = Mockito.mock(TransportClientRx.class);
        EventClientRx eventClientRx = Mockito.mock(EventClientRx.class);
        DnpHeaderData dnpHeaderData = Mockito.mock(DnpHeaderData.class);
        WvAccessControls wvAccessControls = Mockito.mock(WvAccessControls.class);
        WorldviewMetricRegistry worldviewMetricRegistry = Mockito.mock(WorldviewMetricRegistry.class);
        RedisClient redisClient = Mockito.mock(RedisClient.class);
        TLRedisClient tlRedisClient = Mockito.mock(TLRedisClient.class);
        TLAuthzTokenClient tokenClient = Mockito.mock(TLAuthzTokenClient.class);
        ClientSchemaManager realClientSchemaManager = new ClientSchemaManager(SchemaType.S3);

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(dnpContextRx.transport()).thenReturn(transportClientRx);
        Mockito.when(transportClientRx.events()).thenReturn(eventClientRx);
        Mockito.when(solutionClient.id()).thenReturn(SOLUTION_ID);
        Mockito.when(redisClient.init()).thenReturn(Single.just(tlRedisClient));
        Mockito.when(dnpHeaderData.getOwnerId()).thenReturn("owner-1");
        Mockito.when(dnpHeaderData.getContextualOwner()).thenReturn("owner-1");
        Mockito.when(dnpHeaderData.getAppName()).thenReturn("");
        Mockito.when(dnpHeaderData.getDataSpace()).thenReturn("");
        Mockito.when(dnpHeaderData.getProcessNetworkId()).thenReturn("");
        Mockito.when(wvAccessControls.getTokenClient()).thenReturn(tokenClient);
        Mockito.when(tokenClient.getUserId()).thenReturn("user-1");
        Mockito.when(tokenClient.getAgentId()).thenReturn("agent-1");
        Mockito.when(wvAccessControls.hasAccess(Mockito.anyString(), Mockito.anyMap(), Mockito.same(dnpHeaderData),
                        Mockito.anyBoolean(), Mockito.same(realClientSchemaManager), Mockito.anyBoolean(),
                        Mockito.eq(SOLUTION_ID)))
                .thenReturn(true);

        String schema = ResourceUtils.loadResource("extensible/schemas/extensible-test-schema.json");
        Try.run(() -> realClientSchemaManager.loadSchema(realClientSchemaManager.toRegistryInfoList(
                java.util.List.of(schema)).get())).onFailure(throwable -> fail(throwable.getMessage()));
        Schema loadedSchema = realClientSchemaManager.getSchema("masterSchema") != null
                ? realClientSchemaManager.getSchema("masterSchema")
                : realClientSchemaManager.getSchema(
                "Test-application-177825485665766:TestObjectType177825486723324");
        assertNotNull(loadedSchema);

        TestExtensibleClientRxImpl validationClient =
                new TestExtensibleClientRxImpl(contextLogger,
                        dnpContextRx,
                        persister,
                        EXPECTED_TYPE,
                        dnpHeaderData,
                        realClientSchemaManager,
                        wvAccessControls,
                        worldviewMetricRegistry,
                        redisClient,
                        solutionClient);
        validationClient.setTestSchema(loadedSchema);

        String payload = "{\"id\":\"extensible-doc-1\","
                + "\"schemaId\":\"masterSchema\","
                + "\"schemaVersion\":1,"
                + "\"objectType\":\"Test-application-177825485665766:TestObjectType177825486723324\","
                + "\"data\":{"
                + "\"TestAttribute177825486377571\":\"extensible test document\","
                + "\"TestAttribute177825486034829\":true"
                + "}}";
        JsonObject requestObject = JsonObject.fromJson(payload).get();

        ExtensiblePipelineContext context = validationClient.callPreparePipelineContext(
                DOCUMENT_ID,
                requestObject,
                FactGenerator.Action.CREATE,
                writeContext
        ).blockingGet();
        context.setSchema(loadedSchema);
        context.setIsPrimaryObject(false);
        context.setPayloadFromRequest(context.getObjectFromRequest());

        PipelineRequestContextPack pack = validationClient.callProcessPipelineRequest(context).blockingGet();

        assertNotNull(pack);
        assertSame(context, pack.getPipelineRequestContextList().getFirst());
        assertNotNull(context.getPayloadFromRequest());
        assertEquals("extensible test document",
                context.getPayloadFromRequest().get("data").get("TestAttribute177825486377571").asText());
        assertTrue(context.getPayloadFromRequest().get("data").get("TestAttribute177825486034829").asBoolean());
        assertTrue(context.getExecutedProcessors().contains("DataValidationProcessor"));
    }

    @Test
    public void testProcessPipelineRequestFailsDataValidationForInvalidPayload() throws Exception {
        ContextLogger contextLogger = Mockito.mock(ContextLogger.class);
        SolutionClient solutionClient = Mockito.mock(SolutionClient.class);
        TransportClientRx transportClientRx = Mockito.mock(TransportClientRx.class);
        EventClientRx eventClientRx = Mockito.mock(EventClientRx.class);
        DnpHeaderData dnpHeaderData = Mockito.mock(DnpHeaderData.class);
        WvAccessControls wvAccessControls = Mockito.mock(WvAccessControls.class);
        WorldviewMetricRegistry worldviewMetricRegistry = Mockito.mock(WorldviewMetricRegistry.class);
        RedisClient redisClient = Mockito.mock(RedisClient.class);
        TLRedisClient tlRedisClient = Mockito.mock(TLRedisClient.class);
        TLAuthzTokenClient tokenClient = Mockito.mock(TLAuthzTokenClient.class);
        ClientSchemaManager realClientSchemaManager = new ClientSchemaManager(SchemaType.S3);

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(dnpContextRx.transport()).thenReturn(transportClientRx);
        Mockito.when(transportClientRx.events()).thenReturn(eventClientRx);
        Mockito.when(solutionClient.id()).thenReturn(SOLUTION_ID);
        Mockito.when(redisClient.init()).thenReturn(Single.just(tlRedisClient));
        Mockito.when(dnpHeaderData.getOwnerId()).thenReturn("owner-1");
        Mockito.when(dnpHeaderData.getContextualOwner()).thenReturn("owner-1");
        Mockito.when(dnpHeaderData.getAppName()).thenReturn("");
        Mockito.when(dnpHeaderData.getDataSpace()).thenReturn("");
        Mockito.when(dnpHeaderData.getProcessNetworkId()).thenReturn("");
        Mockito.when(wvAccessControls.getTokenClient()).thenReturn(tokenClient);
        Mockito.when(tokenClient.getUserId()).thenReturn("user-1");
        Mockito.when(tokenClient.getAgentId()).thenReturn("agent-1");
        Mockito.when(wvAccessControls.hasAccess(Mockito.anyString(), Mockito.anyMap(), Mockito.same(dnpHeaderData),
                        Mockito.anyBoolean(), Mockito.same(realClientSchemaManager), Mockito.anyBoolean(),
                        Mockito.eq(SOLUTION_ID)))
                .thenReturn(true);

        String schema = ResourceUtils.loadResource("extensible/schemas/extensible-test-schema.json");
        Try.run(() -> realClientSchemaManager.loadSchema(realClientSchemaManager.toRegistryInfoList(
                java.util.List.of(schema)).get())).onFailure(throwable -> fail(throwable.getMessage()));
        Schema loadedSchema = realClientSchemaManager.getSchema("masterSchema") != null
                ? realClientSchemaManager.getSchema("masterSchema")
                : realClientSchemaManager.getSchema(
                "Test-application-177825485665766:TestObjectType177825486723324");
        assertNotNull(loadedSchema);

        TestExtensibleClientRxImpl validationClient =
                new TestExtensibleClientRxImpl(contextLogger,
                        dnpContextRx,
                        persister,
                        EXPECTED_TYPE,
                        dnpHeaderData,
                        realClientSchemaManager,
                        wvAccessControls,
                        worldviewMetricRegistry,
                        redisClient,
                        solutionClient);
        validationClient.setTestSchema(loadedSchema);

        String payload = "{\"id\":\"extensible-doc-1\","
                + "\"schemaId\":\"masterSchema\","
                + "\"schemaVersion\":1,"
                + "\"objectType\":\"Test-application-177825485665766:TestObjectType177825486723324\","
                + "\"data\":{"
                + "\"TestAttribute177825486377571\":\"extensible test document\""
                + "}}";
        JsonObject requestObject = JsonObject.fromJson(payload).get();

        ExtensiblePipelineContext context = validationClient.callPreparePipelineContext(
                DOCUMENT_ID,
                requestObject,
                FactGenerator.Action.CREATE,
                writeContext
        ).blockingGet();
        context.setSchema(loadedSchema);
        context.setIsPrimaryObject(false);
        context.setPayloadFromRequest(context.getObjectFromRequest());

        validationClient.callProcessPipelineRequest(context)
                .test()
                .assertError(Throwable.class);
    }

    @Test
    public void testAccessControlProcessorAllowsWriteWhenAccessIsGranted() throws Exception {
        AccessControlProcessor processor = new AccessControlProcessor();
        ContextLogger packLogger = Mockito.mock(ContextLogger.class);
        PipelineRequestContextPack pack = ProcessChainUtils.createPipelineRequestContextPack(packLogger);
        String payload = "{\"id\":\"extensible-doc-1\","
                + "\"schemaId\":\"masterSchema\","
                + "\"schemaVersion\":1,"
                + "\"data\":{\"name\":\"extensible test document\"}}";
        JsonObject requestObject = JsonObject.fromJson(payload).get();
        ExtensiblePipelineContext context = client.callPreparePipelineContext(
                DOCUMENT_ID,
                requestObject,
                FactGenerator.Action.CREATE,
                writeContext
        ).blockingGet();
        pack.getPipelineRequestContextList().add(context);

        Mockito.when(wvAccessControls.hasAccess(Mockito.eq(DOCUMENT_ID), Mockito.anyMap(), Mockito.same(dnpHeaderData),
                        Mockito.eq(false), Mockito.same(clientSchemaManager), Mockito.eq(true), Mockito.eq(SOLUTION_ID)))
                .thenReturn(true);

        PipelineRequestContextPack result = processor.process(pack).blockingGet();

        assertSame(pack, result);
        assertTrue(context.getExecutedProcessors().contains("AccessControlProcessor"));
    }

    @Test
    public void testAccessControlProcessorFailsWhenAccessIsDenied() throws Exception {
        AccessControlProcessor processor = new AccessControlProcessor();
        ContextLogger packLogger = Mockito.mock(ContextLogger.class);
        PipelineRequestContextPack pack = ProcessChainUtils.createPipelineRequestContextPack(packLogger);
        String payload = "{\"id\":\"extensible-doc-1\","
                + "\"schemaId\":\"masterSchema\","
                + "\"schemaVersion\":1,"
                + "\"data\":{\"name\":\"extensible test document\"}}";
        JsonObject requestObject = JsonObject.fromJson(payload).get();
        ExtensiblePipelineContext context = client.callPreparePipelineContext(
                DOCUMENT_ID,
                requestObject,
                FactGenerator.Action.CREATE,
                writeContext
        ).blockingGet();
        pack.getPipelineRequestContextList().add(context);

        Mockito.when(wvAccessControls.hasAccess(Mockito.eq(DOCUMENT_ID), Mockito.anyMap(), Mockito.same(dnpHeaderData),
                        Mockito.eq(false), Mockito.same(clientSchemaManager), Mockito.eq(true), Mockito.eq(SOLUTION_ID)))
                .thenReturn(false);

        processor.process(pack)
                .test()
                .assertError(AccessDeniedException.class);
    }

    private static class TestExtensibleClientRxImpl extends ExtensibleClientRxImpl {
        private Schema testSchema;
        private boolean bypassPipeline;

        TestExtensibleClientRxImpl(ContextLogger logger,
                                   DnpContextRx dnpContextRx,
                                   CustomPersister persister,
                                   String type,
                                   DnpHeaderData dnpHeaderData,
                                   ClientSchemaManager clientSchemaManager,
                                   WvAccessControls wvAccessControls,
                                   WorldviewMetricRegistry worldviewMetricRegistry,
                                   RedisClient redisClient,
                                   SolutionClient solutionClient) {
            super(logger,
                    dnpContextRx,
                    persister,
                    type,
                    dnpHeaderData,
                    clientSchemaManager,
                    wvAccessControls,
                    worldviewMetricRegistry,
                    redisClient,
                    solutionClient);
        }

        Single<ExtensiblePipelineContext> callPreparePipelineContext(String fullKey,
                                                                     JsonObject objectFromRequest,
                                                                     FactGenerator.Action action,
                                                                     WriteContext writeContext) {
            return preparePipelineContext(fullKey, objectFromRequest, action, writeContext);
        }

        Single<PipelineRequestContextPack> callProcessPipelineRequest(ExtensiblePipelineContext context) {
            return processPipelineRequest(context);
        }

        void setTestSchema(Schema testSchema) {
            this.testSchema = testSchema;
        }

        void setBypassPipeline(boolean bypassPipeline) {
            this.bypassPipeline = bypassPipeline;
        }

        @Override
        protected Schema fetchSchema(String keyToGetSchema, int schemaVersion, String subTypeName) {
            return testSchema;
        }

        @Override
        protected Single<WriteResult> upsertInternal(String payload, WriteContext writeContext, boolean update)
                throws BadRequestException {
            if (bypassPipeline) {
                return persister.putObject(dnpContextRx, payload, writeContext);
            }
            return super.upsertInternal(payload, writeContext, update);
        }
    }
}
