package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.SearchResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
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
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class ExtensibleClientRxImplTest {

    private static final String EXPECTED_TYPE = "default-type";
    private static final String OWNER_ID = "owner-1";
    private static final String APP_NAME = "test-app";
    private static final String DATA_SPACE = "test-ds";
    private static final String PROCESS_NETWORK_ID = "pn-1";
    private static final String SOLUTION_ID = "solution-1";

    private TestExtensibleClientRxImpl client;
    private WorldviewClientRx worldviewClientRx;
    private WriteContext writeContext;
    private ReadContext readContext;
    private ContextLogger contextLogger;
    private DnpContextRx dnpContextRx;
    private ClientSchemaManager clientSchemaManager;

    @Before
    public void setUp() {
        dnpContextRx = Mockito.mock(DnpContextRx.class);
        worldviewClientRx = Mockito.mock(WorldviewClientRx.class);
        contextLogger = Mockito.mock(ContextLogger.class);
        DnpHeaderData dnpHeaderData = Mockito.mock(DnpHeaderData.class);
        clientSchemaManager = Mockito.mock(ClientSchemaManager.class);
        WvAccessControls wvAccessControls = Mockito.mock(WvAccessControls.class);
        WorldviewMetricRegistry worldviewMetricRegistry = Mockito.mock(WorldviewMetricRegistry.class);
        RedisClient redisClient = Mockito.mock(RedisClient.class);
        SolutionClient solutionClient = Mockito.mock(SolutionClient.class);
        EventClientRx eventClientRx = Mockito.mock(EventClientRx.class);
        TransportClientRx transportClientRx = Mockito.mock(TransportClientRx.class);
        TLAuthzTokenClient tokenClient = Mockito.mock(TLAuthzTokenClient.class);

        writeContext = Mockito.mock(WriteContext.class);
        readContext = Mockito.mock(ReadContext.class);

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(dnpContextRx.worldview()).thenReturn(worldviewClientRx);
        Mockito.when(dnpContextRx.transport()).thenReturn(transportClientRx);
        Mockito.when(transportClientRx.events()).thenReturn(eventClientRx);
        Mockito.when(wvAccessControls.getTokenClient()).thenReturn(tokenClient);
        Mockito.when(solutionClient.id()).thenReturn(SOLUTION_ID);
        Mockito.when(dnpHeaderData.getOwnerId()).thenReturn(OWNER_ID);
        Mockito.when(dnpHeaderData.getContextualOwner()).thenReturn(OWNER_ID);
        Mockito.when(dnpHeaderData.getAppName()).thenReturn(APP_NAME);
        Mockito.when(dnpHeaderData.getDataSpace()).thenReturn(DATA_SPACE);
        Mockito.when(dnpHeaderData.getProcessNetworkId()).thenReturn(PROCESS_NETWORK_ID);

        ExtensibleClientRxBuilder builder = new ExtensibleClientRxBuilder()
                .withDnpContextRx(dnpContextRx)
                .withType(EXPECTED_TYPE)
                .withContextLogger(contextLogger)
                .withDnpHeaderData(dnpHeaderData)
                .withWvAccessControls(wvAccessControls)
                .withSchemaValidator(clientSchemaManager)
                .withRedisClient(redisClient)
                .withSolutionClient(solutionClient);

        TestExtensibleClientRxImpl realClient =
                new TestExtensibleClientRxImpl(dnpContextRx, worldviewMetricRegistry, builder);
        Mockito.when(worldviewClientRx.extensible(Mockito.anyString())).thenAnswer(invocation -> {
            String requestedType = invocation.getArgument(0);
            realClient.setType(requestedType);
            return realClient;
        });
        client = (TestExtensibleClientRxImpl) dnpContextRx.worldview().extensible(EXPECTED_TYPE);
    }

    @Test
    public void testUpsertReturnsExpectedResponse() {
        String payload = "{\"id\":\"extensible-doc-1\",\"name\":\"extensible test document\"}";
        WriteResult actual = client.upsert(payload, writeContext).blockingGet();

        assertNotNull(actual);
        assertNotNull(actual.responseMetadata());
    }

    @Test
    public void testGetReturnsExpectedResponse() {
        ReadResult actual = client.get("id-1", readContext).blockingGet();

        assertNotNull(actual);
        assertNotNull(actual.responseMetadata());
        Mockito.verify(contextLogger).info("ExtensibleClient get request called  for type: " + EXPECTED_TYPE);
    }

    @Test
    public void testSearchReturnsExpectedResponse() {
        SearchResult actual = client.search(new Query(), readContext).blockingGet();

        assertNotNull(actual);
        assertNotNull(actual.responseMetadata());
        Mockito.verify(contextLogger).info("ExtensibleClient search request called  for type: " + EXPECTED_TYPE);
    }

    @Test
    public void testPreparePipelineContextPopulatesExpectedFieldsForCreate() throws Exception {
        String documentId = "extensible-doc-1";
        String payload = "{\"id\":\"extensible-doc-1\",\"name\":\"extensible test document\"}";
        JsonObject requestObject = JsonObject.fromJson(payload).get();

        ExtensiblePipelineContext context = client.callPreparePipelineContext(
                documentId,
                requestObject,
                null,
                FactGenerator.Action.CREATE,
                writeContext
        ).blockingGet();

        assertEquals(documentId, context.getObjectId());
        assertEquals(FactGenerator.Action.CREATE, context.getAction());
        assertFalse(context.isUpdate());
        assertNull(context.getSubType());
        assertEquals(SOLUTION_ID, context.getSolutionId());
        assertSame(writeContext, context.getWriteContext());
        assertSame(clientSchemaManager, context.getSchemaManager());
        assertEquals("", context.getReasonForChange());
        assertEquals("", context.getOnBehalfOfApplication());
        assertEquals("extensible test document", context.getObjectFromRequest().get("name").asText());
        assertNull(context.getPayloadFromRequest());
        assertNotNull(context.getObjectFromStore());
        assertTrue(context.getObjectFromStore().isEmpty());
        assertTrue(context.getPayloadFromStore().isEmpty());
    }

    @Test
    public void testProcessPipelineRequestRunsProcessorsInOrder() throws Exception {
        String documentId = "extensible-doc-1";
        String payload = "{\"id\":\"extensible-doc-1\",\"name\":\"extensible test document\"}";
        JsonObject requestObject = JsonObject.fromJson(payload).get();
        ExtensiblePipelineContext context = client.callPreparePipelineContext(
                documentId,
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

    private static final class TestExtensibleClientRxImpl extends ExtensibleClientRxImpl {

        private TestExtensibleClientRxImpl(
                DnpContextRx dnpContextRx,
                WorldviewMetricRegistry worldviewMetricRegistry,
                ExtensibleClientRxBuilder builder) {
            super(dnpContextRx, worldviewMetricRegistry, builder);
        }

        private Single<ExtensiblePipelineContext> callPreparePipelineContext(
                String fullKey,
                JsonObject objectFromRequest,
                JsonObject objectFromStore,
                FactGenerator.Action action,
                WriteContext writeContext) {
            return preparePipelineContext(fullKey, objectFromRequest, objectFromStore, action, writeContext);
        }

        private Single<PipelineRequestContextPack> callProcessPipelineRequest(
                ExtensiblePipelineContext pipelineContext) {
            return processPipelineRequest(pipelineContext);
        }
    }
}
