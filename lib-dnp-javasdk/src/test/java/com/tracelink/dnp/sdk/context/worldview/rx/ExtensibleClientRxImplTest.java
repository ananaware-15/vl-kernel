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
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.pipeline.context.ExtensiblePipelineContext;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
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

public class ExtensibleClientRxImplTest {

    private static final String EXPECTED_TYPE = "default-type";
    private static final String SOLUTION_ID = "solution-1";
    private static final String DOCUMENT_ID = "extensible-doc-1";
    private static final String DOCUMENT_PAYLOAD =
            "{\"id\":\"extensible-doc-1\",\"name\":\"extensible test document\"}";

    private TestExtensibleClientRxImpl client;
    private DnpContextRx dnpContextRx;
    private CustomPersister persister;
    private WriteContext writeContext;
    private ReadContext readContext;

    @Before
    public void setUp() {
        dnpContextRx = Mockito.mock(DnpContextRx.class);
        WorldviewClientRx worldviewClientRx = Mockito.mock(WorldviewClientRx.class);
        ContextLogger contextLogger = Mockito.mock(ContextLogger.class);
        SolutionClient solutionClient = Mockito.mock(SolutionClient.class);
        TransportClientRx transportClientRx = Mockito.mock(TransportClientRx.class);
        EventClientRx eventClientRx = Mockito.mock(EventClientRx.class);
        DnpHeaderData dnpHeaderData = Mockito.mock(DnpHeaderData.class);
        ClientSchemaManager clientSchemaManager = Mockito.mock(ClientSchemaManager.class);
        WvAccessControls wvAccessControls = Mockito.mock(WvAccessControls.class);
        WorldviewMetricRegistry worldviewMetricRegistry = Mockito.mock(WorldviewMetricRegistry.class);
        RedisClient redisClient = Mockito.mock(RedisClient.class);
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
        WriteResult result = Mockito.mock(WriteResult.class);
        Mockito.when(persister.putObject(dnpContextRx, DOCUMENT_PAYLOAD, writeContext)).thenReturn(Single.just(result));

        client.upsert(DOCUMENT_PAYLOAD, writeContext)
                .test()
                .assertValue(result)
                .assertNoErrors();

        Mockito.verify(persister).putObject(dnpContextRx, DOCUMENT_PAYLOAD, writeContext);
    }

    @Test
    public void shouldDispatchSearchToInvokerByType() {
        SearchResult result = Mockito.mock(SearchResult.class);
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
    }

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
        JsonObject requestObject = JsonObject.fromJson(DOCUMENT_PAYLOAD).get();

        ExtensiblePipelineContext context = client.callPreparePipelineContext(
                DOCUMENT_ID,
                requestObject,
                null,
                FactGenerator.Action.CREATE,
                writeContext
        ).blockingGet();

        assertEquals(DOCUMENT_ID, context.getObjectId());
        assertEquals(FactGenerator.Action.CREATE, context.getAction());
        assertFalse(context.isUpdate());
        assertNull(context.getSubType());
        assertEquals(SOLUTION_ID, context.getSolutionId());
        assertSame(writeContext, context.getWriteContext());
        assertNotNull(context.getSchemaManager());
        assertEquals("", context.getReasonForChange());
        assertEquals("", context.getOnBehalfOfApplication());
        assertEquals("extensible test document", context.getObjectFromRequest().get("name").asText());
        assertNull(context.getPayloadFromRequest());
        assertNotNull(context.getObjectFromStore());
        assertTrue(context.getObjectFromStore().isEmpty());
        assertTrue(context.getPayloadFromStore().isEmpty());
    }

    @Test
    public void testProcessPipelineRequestRunsProcessorsInOrder() {
        JsonObject requestObject = JsonObject.fromJson(DOCUMENT_PAYLOAD).get();
        ExtensiblePipelineContext context = client.callPreparePipelineContext(
                DOCUMENT_ID,
                requestObject,
                null,
                FactGenerator.Action.CREATE,
                writeContext
        ).blockingGet();

        PipelineRequestContextPack pack = client.callProcessPipelineRequest(context).blockingGet();

        assertNotNull(pack);
        assertEquals(1, pack.getPipelineRequestContextList().size());
        assertSame(context, pack.getPipelineRequestContextList().get(0));
        assertNotNull(context.getDataModel());
        assertTrue(context.getDataModel().isEmpty());
        assertNull(context.getRuleValidatorManager());
        assertNotNull(context.getAttributeVsDataMeshFlagMap());
        assertTrue(context.getAttributeVsDataMeshFlagMap().isEmpty());
        assertFalse(context.getIsAudited());
        assertFalse(context.getSemanticSearchEnabled());
        assertNull(context.getPayloadFromRequest());
        assertEquals(3, context.getExecutedProcessors().size());
        assertEquals("AccessControlProcessor", context.getExecutedProcessors().get(0));
        assertEquals("PreWorkflowProcessor", context.getExecutedProcessors().get(1));
        assertEquals("PostWorkflowProcessor", context.getExecutedProcessors().get(2));
    }

    private static class TestExtensibleClientRxImpl extends ExtensibleClientRxImpl {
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
                                                                     JsonObject objectFromStore,
                                                                     FactGenerator.Action action,
                                                                     WriteContext writeContext) {
            return preparePipelineContext(fullKey, objectFromRequest, objectFromStore, action, writeContext);
        }

        Single<PipelineRequestContextPack> callProcessPipelineRequest(ExtensiblePipelineContext context) {
            return processPipelineRequest(context);
        }
    }
}
