package com.tracelink.dnp.sdk.database.worldview;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv6.DatameshPipelineManagerDataMeshFactV6;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.database.worldview.util.MockDnpContext;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBProcessorChainBase;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.result.ReadResultEntry;
import com.tracelink.wv.utils.common.model.misc.Metadata;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.buildSimpleDnpUserNameEQQuery;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.generateRandomDnpUsers;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.randomDnpUser;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_SINGLE_BATCH_DELETE_RESULT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_SINGLE_BATCH_WRITE_RESULT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetDeleteBatchResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetReadResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetWriteBatchResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.assertTargetWriteResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.randomKey;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.randomKeys;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * This class includes all positive unit tests for TLDBClientImpl.java
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class, EnvironmentUtils.class})
public class TLDBClientPositiveTest {

    private ContextLogger logger = DnpLoggerFactory.builder().createLogger("TLDBclientImplTest");

    private Vertx vertx = Vertx.vertx();

    private final String APP_NAME = "TLDBClientImplTest";
    private final String DATASPACE = "default";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);

    private DbConfig dbConfig;
    private TLDBDelegator delegator;
    private TLDBProcessorChainBase client;
    private TLDBMetricRegistry tldbMetricRegistry;
    private ModuleContext moduleContext;
    private TLDatabaseRx internalTLDB = spy(new TLDatabaseRxPositiveTestImp());
    private MemcachedClientRx memcachedClient = Mockito.mock(MemcachedClientRx.class);
    private DnpContext dnpContext = spy(DnpContext.class);
    private SolutionClient solutionClient = spy(SolutionClient.class);
    private WvFactGenerationConfig wvFactGenerationConfig;
    private PipelineRequestContextPack contextPack;


    @Before
    public void before() throws JsonProcessingException {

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
        Whitebox.setInternalState(delegator, "internalDatabase", internalTLDB);

        //add mock metric registry to avoid npe for getOne related tests
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        TestUtils.setupMicrometerMetrics();
        tldbMetricRegistry = new TLDBMetricRegistry(TLDBDelegator.class, moduleContext);
        Whitebox.setInternalState(delegator, "tldbMetricRegistry", tldbMetricRegistry);
        doReturn(spy(TransportClient.class)).when(dnpContext).transport();
        when(dnpContext.transport().events()).thenReturn(spy(EventClient.class));
        when(dnpContext.transport().messages()).thenReturn(spy(MessageClient.class));
        when(dnpContext.transport().messages().getMpfVersion()).thenReturn(MPFVersion.V1);

        client = new TLDBProcessorChainBase(delegator);
        client = spy(client);
        Whitebox.setInternalState(client, "dnpContext", dnpContext);
        wvFactGenerationConfig = WvFactGenerationConfig.create(false, false);
        Whitebox.setInternalState(client, "wvFactGenerationConfig", wvFactGenerationConfig);
        Whitebox.setInternalState(client, "tldbMetricRegistry", tldbMetricRegistry);

        doReturn(Single.just(new PipelineRequestContextPack()))
                .when(client)
                .requestProcessorChain(anyMap(), any(TLDBDelegator.WriteContextPack.class),
                        any(TLDBDelegator.class), anyMap(),anyMap());

        doReturn(solutionClient).when(dnpContext).solution();
        doReturn("solutionId").when(solutionClient).id();

        when(dnpContext.log()).thenReturn(logger);

        TestUtils.setupThreading();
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

    public ReadContext mockReadContext() {
        ReadContext readContext = new ReadContext();
        Whitebox.setInternalState(readContext, "keyOnly", false);
        Whitebox.setInternalState(readContext, "contextLogger", logger);
        return readContext;
    }

    @Test
    public void insertOnePositiveTest() {
        doReturn(Single.just(MOCKING_SINGLE_BATCH_WRITE_RESULT)).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(MOCKING_SINGLE_BATCH_WRITE_RESULT, true);
        WriteResult writeResult = client.insertOne(randomDnpUser(), mockWriteContext()).get();
        assertEquals(expectedResult, writeResult);
    }

    private ReadResultEntry getOneReadResultEntry() {
        Metadata.Builder metadataBldr = new Metadata.Builder();
        Metadata metadata =
                metadataBldr.setDataVersion(1)
                            .setKey("abc123-pk")
                            .setSchemaId("wv:user-schema:v1")
                            .setSchemaVersion(1)
                            .setDbTxId(8)
                            .build();
        ReadResultEntry readResultEntry = new ReadResultEntry("abc123-pk", "{ \"field1\": \"value1\"}", metadata);

        return readResultEntry;
    }

    @Test
    public void getOneFromCacheTest() {
        client.getOne(randomKey(), mockReadContext()).get();
    }

    @Test
    public void getOnePositiveTest() throws Exception {
        ReadResult readResult = client.getOne(randomKey(), mockReadContext()).get();
        assertTargetReadResult(readResult, TLDatabaseRxPositiveTestImp.MOCKING_READ_RESULT);
    }

    @Test
    public void deleteOnePositiveTest() {
        doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
        doReturn(Single.just(MOCKING_SINGLE_BATCH_DELETE_RESULT)).when(internalTLDB).saveMany(any(),any());
        DeleteResult expectedResult = new WorldviewDeleteResultImpl(MOCKING_SINGLE_BATCH_DELETE_RESULT);
        String deleteKey = MOCKING_SINGLE_BATCH_DELETE_RESULT.getDeletedKeys().get(0);

        DeleteResult deleteResult = client.deleteOne(deleteKey, mockWriteContext()).get();
        assertEquals(expectedResult, deleteResult);
    }

    @Test
    public void saveOnePositiveTest() {
        doReturn(Single.just(MOCKING_SINGLE_BATCH_WRITE_RESULT)).when(internalTLDB).saveMany(any(),any(),anyMap());
        WriteResult expectedResult = new WorldviewWriteResultImpl(MOCKING_SINGLE_BATCH_WRITE_RESULT, true);
        WriteResult actualResult = client.saveOne(TLDBTestUtils.getRegularJson(), mockWriteContext()).get();
        assertEquals(expectedResult, actualResult);
    }

    @Test
    public void getOneAfterTransactionPositiveTest() {
        String json = randomDnpUser();
        // Write one record, retrieve PK for get request. The dataVersion is 0.
        WriteResult writeResult = client.insertOne(json, mockWriteContext()).get();
        String key = writeResult.documents().get(0).primaryKey();

        try {
            client.getOneAfterTransaction(key, 2, mockReadContext()).get();
            fail("getOneAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Requested transaction id is not present with the node at this moment"));
        }
    }

    @Test
    public void getOneLatestPositiveTest() {
        ReadResult readLatestResult = client.getOneLatest(randomKey(), mockReadContext()).get();
        assertTargetReadResult(readLatestResult, TLDatabaseRxPositiveTestImp.MOCKING_READ_RESULT);
    }


    @Test
    public void getByIdPositiveTest() {
        ReadResult res = client.getById(randomKey(), Sets.newHashSet(Guid.type1()), mockReadContext()).get();
        assertTargetReadResult(res, TLDatabaseRxPositiveTestImp.MOCKING_READ_RESULT);
    }

    @Test
    public void getByIdAfterTransactionPositiveTest() {
        try {
            client.getByIdAfterTransaction(randomKey(), Sets.newHashSet(Guid.type1()), 2, mockReadContext()).get();
            fail("getByIdAfterTransaction test failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Requested transaction id is not present with the node at this moment"));
        }
    }

    @Test
    public void getByIdLatestPositiveTest() {
        ReadResult res = client.getByIdLatest(randomKey(), Sets.newHashSet(Guid.type1()), mockReadContext()).get();
        assertTargetReadResult(res, TLDatabaseRxPositiveTestImp.MOCKING_READ_RESULT);
    }

    @Test
    public void insertManyPositiveTest() {
        List<String> docs = generateRandomDnpUsers(2);

        doReturn(Single.just(MOCKING_BATCH_WRITE_RESULT)).when(internalTLDB).saveMany(any(),any());
        WriteResult expectedResult = new WorldviewWriteResultImpl(MOCKING_BATCH_WRITE_RESULT, true);

        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();
        assertEquals(expectedResult, writeResult);
    }

    @Test
    public void getManyPositiveTest() {
        ReadResult readResult = client.getMany(randomKeys(2), mockReadContext()).get();
        assertTargetReadResult(readResult, TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_READ_RESULT);
    }

    @Test
    public void getManyAfterTransactionPositiveTest() {
        try {
            client.getManyAfterTransaction(randomKeys(2), 2, mockReadContext()).get();
            fail("getManyAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Requested transaction id is not present with the node at this moment"));
        }
    }

    @Test
    public void getManyLatestPositiveTest() {
        ReadResult readLatestResult = client.getManyLatest(randomKeys(2), mockReadContext()).get();
        assertTargetReadResult(readLatestResult, TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_READ_RESULT);
    }

    @Test
    public void saveManyPositiveTest() {
        WriteResult writeResult = client.saveMany(generateRandomDnpUsers(2), mockWriteContext()).get();
        assertTargetWriteBatchResult(writeResult, TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT);
    }

    @Test
    public void deleteManyPositiveTest() {
        doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
        DeleteResult deleteResult = client.deleteMany(randomKeys(2), mockWriteContext()).get();
        assertTargetDeleteBatchResult(deleteResult, TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT);
    }

    @Test
    public void scanPositiveTest() {
        ReadResult scanResult = client.scan(randomKey(), 10, mockReadContext()).get();
        assertTargetReadResult(scanResult, TLDatabaseRxPositiveTestImp.MOCKING_SCAN_RESULT);
    }

    @Test
    public void scanAfterTransactionPositiveTest() {
        try {
            client.scanAfterTransaction(randomKey(), 10, 2, mockReadContext()).get();
            fail("scanAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Requested transaction id is not present with the node at this moment"));
        }
    }

    @Test
    public void scanLatestPositiveTest() {
        ReadResult scanResult = client.scanLatest(randomKey(), 10, mockReadContext()).get();
        assertTargetReadResult(scanResult, TLDatabaseRxPositiveTestImp.MOCKING_SCAN_RESULT);
    }

    @Test
    public void queryNormalPositiveTest() {
        Query query = buildSimpleDnpUserNameEQQuery("testUser", "", 10);
        ReadResult queryResult = client.query(query, mockReadContext()).get();
        assertTargetReadResult(queryResult, TLDatabaseRxPositiveTestImp.MOCKING_QUERY_RESULT);
    }

    @Test
    public void queryAfterTransactionPositiveTest() {
        Query query = buildSimpleDnpUserNameEQQuery("test", "", 10);
        try {
            client.queryAfterTransaction(query, 2, mockReadContext()).get();
            fail("queryAfterTransactionPositiveTest failed. Should throw a BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("Requested transaction id is not present with the node at this moment"));
        }
    }

    @Test
    public void queryLatestPositiveTest() {
        Query query = buildSimpleDnpUserNameEQQuery("test", "", 10);
        ReadResult queryResult = client.queryLatest(query, mockReadContext()).get();
        assertTargetReadResult(queryResult, TLDatabaseRxPositiveTestImp.MOCKING_QUERY_RESULT);
    }

    @Test
    public void createWriteBatchPositiveTest() throws DnpException {
        assertTrue(client.createWriteBatch() instanceof WriteBatch);
    }

    @Test
    public void batchWritePositiveTest() throws DnpException {
        WriteBatch batch = client.createWriteBatch();
        batch.create(generateRandomDnpUsers(10));
        BatchWriteResult result = client.batchWrite(batch, mockWriteContext()).get();
        assertTargetWriteResult(result, TLDatabaseRxPositiveTestImp.MOCKING_BATCH_WRITE_RESULT);
    }

    @Test
    public void dnpContextTest() {
        TLDBClientImpl client1 = new TLDBClientImpl(delegator);
        client1.setContext(new MockDnpContext());
        DnpContext context1 = Whitebox.getInternalState(client1, "dnpContext");
        assertNotNull(context1);

        TLDBClientImpl client2 = new TLDBClientImpl(delegator);
        client2.setContext(new MockDnpContext());
        DnpContext context2 = Whitebox.getInternalState(client2, "dnpContext");
        assertNotNull(context2);

        assertNotEquals(context1, context2);
    }

    @Test
    public void dnpContextUserIdTest() throws Exception {
        // client without dnp context
        TLDBClientImpl client1 = new TLDBClientImpl(delegator);
        assertNull(Whitebox.invokeMethod(client1, "getUserId"));

        // mock owner id
        String userId = Guid.type1();
        DnpContext dnpContext = mockUserId(userId);
        // client with dnp context
        TLDBClientImpl client2 = new TLDBClientImpl(delegator);
        client2.setContext(dnpContext);
        assertEquals(userId, Whitebox.invokeMethod(client2, "getUserId"));
    }

    @Test
    public void dnpContextOwnerIdTest() throws Exception {
        // client without dnp context
        TLDBClientImpl client1 = new TLDBClientImpl(delegator);
        assertNull(Whitebox.invokeMethod(client1, "getOwnerId"));

        // mock owner id
        String ownerId = Guid.type1();
        String appName = RandomStringUtils.randomAlphabetic(5);
        DnpContext dnpContext = mockOwnerId(ownerId, appName);
        // client with dnp context
        TLDBClientImpl client2 = new TLDBClientImpl(delegator);
        client2.setContext(dnpContext);
        assertEquals(ownerId, Whitebox.invokeMethod(client2, "getOwnerId"));
    }

    @Test
    public void dnpContextContextualOwnerIdTest() throws Exception {
        // client without dnp context
        TLDBClientImpl client1 = new TLDBClientImpl(delegator);
        assertNull(Whitebox.invokeMethod(client1, "getContextualOwnerId"));

        // mock owner id
        String ownerId = Guid.type1();
        String appName = RandomStringUtils.randomAlphabetic(5);
        DnpContext dnpContext = mockContextualOwnerId(ownerId);
        // client with dnp context
        TLDBClientImpl client2 = new TLDBClientImpl(delegator);
        client2.setContext(dnpContext);
        assertEquals(ownerId, Whitebox.invokeMethod(client2, "getContextualOwnerId"));
    }

    @Test
    public void dnpContextProcessNetworkIdTest() throws Exception {
        // client without dnp context
        TLDBClientImpl client1 = new TLDBClientImpl(delegator);
        assertNull(Whitebox.invokeMethod(client1, "getProcessNetworkId"));

        // mock owner id
        String processNetworkId = Guid.type1();
        String appName = RandomStringUtils.randomAlphabetic(5);
        DnpContext dnpContext = mockProcessNetworkId(processNetworkId, appName);
        // client with dnp context
        TLDBClientImpl client2 = new TLDBClientImpl(delegator);
        client2.setContext(dnpContext);
        assertEquals(processNetworkId, Whitebox.invokeMethod(client2, "getProcessNetworkId"));
    }

    @Test
    public void contextMembershipTest() throws Exception {
        // client without dnp context
        TLDBClientImpl client1 = new TLDBClientImpl(delegator);
        assertEquals(Sets.newHashSet(), Whitebox.invokeMethod(client1, "getRequesterMemberships"));

        // mock owner id
        String ownerId = Guid.type1();
        String appName = RandomStringUtils.randomAlphabetic(5);
        DnpContext dnpContext = mockOwnerId(ownerId, appName);
        // request as owner
        TLAuthzTokenClient tokenClient = mockMemberships(ownerId, appName, Sets.newHashSet(ownerId));
        TLDBClientImpl client2 = new TLDBClientImpl(delegator);
        client2.setContext(dnpContext);
        client2.setAccessControlContext(tokenClient, false, null);
        assertEquals(Sets.newHashSet(ownerId), Whitebox.invokeMethod(client2, "getRequesterMemberships"));

        // multiple partners
        String nwkNodeId1 = Guid.type1();
        String nwkNodeId2 = Guid.type1();
        tokenClient = mockMemberships(ownerId, appName, Sets.newHashSet(nwkNodeId1, nwkNodeId2));
        client2.setAccessControlContext(tokenClient, false, null);
        assertEquals(Sets.newHashSet(nwkNodeId1, nwkNodeId2), Whitebox.invokeMethod(client2, "getRequesterMemberships"));

        // no membership
        tokenClient = mockMemberships(ownerId, appName, Sets.newHashSet());
        client2.setAccessControlContext(tokenClient, false, null);
        assertEquals(Sets.newHashSet(), Whitebox.invokeMethod(client2, "getRequesterMemberships"));
    }

    @Test
    public void processNetworkMembershipTest() throws Exception {
        // client without dnp context
        TLDBClientImpl client1 = new TLDBClientImpl(delegator);
        assertEquals(Sets.newHashSet(), Whitebox.invokeMethod(client1, "getProcessNetworkMemberships"));

        // mock owner id
        String processNetworkId = Guid.type1();
        String appName = RandomStringUtils.randomAlphabetic(5);
        DnpContext dnpContext = mockProcessNetworkId(processNetworkId, appName);
        // request as owner
        TLAuthzTokenClient tokenClient = mockProcessNetworkMemberships(processNetworkId,
                Sets.newHashSet(processNetworkId));
        TLDBClientImpl client2 = new TLDBClientImpl(delegator);
        client2.setContext(dnpContext);
        client2.setAccessControlContext(tokenClient, false, null);
        assertEquals(Sets.newHashSet(processNetworkId), Whitebox.invokeMethod(client2,
                "getProcessNetworkMemberships"));

        // multiple partners
        String nwkNodeId1 = Guid.type1();
        String nwkNodeId2 = Guid.type1();
        tokenClient = mockProcessNetworkMemberships(processNetworkId, Sets.newHashSet(nwkNodeId1, nwkNodeId2));
        client2.setAccessControlContext(tokenClient, false, null);
        assertEquals(Sets.newHashSet(nwkNodeId1, nwkNodeId2), Whitebox.invokeMethod(client2,
                "getProcessNetworkMemberships"));

        // no membership
        tokenClient = mockProcessNetworkMemberships(processNetworkId, Sets.newHashSet());
        client2.setAccessControlContext(tokenClient, false, null);
        assertEquals(Sets.newHashSet(), Whitebox.invokeMethod(client2,
                "getProcessNetworkMemberships"));
    }

    @Test
    public void contextLinkingTest() throws Exception {
        TLDBClientImpl client = new TLDBClientImpl(delegator);
        client.setAccessControlContext(null, true, Set.of("xde:screen"));
        assertTrue(Whitebox.invokeMethod(client, "isLinking"));
        assertEquals(Set.of("xde:screen"), Whitebox.invokeMethod(client, "getLinkingOff"));
        client.setAccessControlContext(null, false, null);
        assertFalse(Whitebox.invokeMethod(client, "isLinking"));
        assertNull(Whitebox.invokeMethod(client, "getLinkingOff"));
    }

    private DnpContext mockUserId(String userId) {
        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.userId()).thenReturn(userId);
        Headers headers = mock(Headers.class);
        when(headers.event()).thenReturn(eventHeaders);
        DnpContext dnpContext = mock(DnpContext.class);
        when(dnpContext.headers()).thenReturn(headers);
        return dnpContext;
    }

    private DnpContext mockOwnerId(String ownerId, String appName) {
        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.ownerId()).thenReturn(ownerId);
        when(eventHeaders.appName()).thenReturn(appName);
        Headers headers = mock(Headers.class);
        when(headers.event()).thenReturn(eventHeaders);
        DnpContext dnpContext = mock(DnpContext.class);
        when(dnpContext.headers()).thenReturn(headers);
        return dnpContext;
    }

    private DnpContext mockContextualOwnerId(String contextualOwnerId) {
        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.contextualOwner()).thenReturn(contextualOwnerId);
        Headers headers = mock(Headers.class);
        when(headers.event()).thenReturn(eventHeaders);
        DnpContext dnpContext = mock(DnpContext.class);
        when(dnpContext.headers()).thenReturn(headers);
        return dnpContext;
    }

    private DnpContext mockProcessNetworkId(String processNetworkId, String appName) {
        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.processNetworkId()).thenReturn(processNetworkId);
        when(eventHeaders.appName()).thenReturn(appName);
        Headers headers = mock(Headers.class);
        when(headers.event()).thenReturn(eventHeaders);
        DnpContext dnpContext = mock(DnpContext.class);
        when(dnpContext.headers()).thenReturn(headers);
        return dnpContext;
    }

    private TLAuthzTokenClient mockMemberships(String appOwnerId, String appName, Set<String> memberships) {
        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);
        when(tokenClient.getMembershipNetworkNodeId(appOwnerId, appName)).thenReturn(memberships);
        return tokenClient;
    }

    private TLAuthzTokenClient mockProcessNetworkMemberships(String processNetwork, Set<String> memberships) {
        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);
        when(tokenClient.getProcessNetworkMembershipNetworkNodeIds(processNetwork)).thenReturn(memberships);
        return tokenClient;
    }

    @Test
    public void publishFactsTest() {
        createMockContextPack();
        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Try.run(() -> {
                    System.out.println("Success");
                }));

        client.publishFactMessage(contextPack)
                .test()
                .assertSubscribed()
                .assertComplete()
                .assertValue(contextPack);
        verify(dnpContext.transport().messages(), times(12)).publishFact(anyString(), any());
    }

    @Test
    public void publishFactsFailureTest() {
        createMockContextPack();
        DatameshPipelineManagerDataMeshFactV6 failingFact = new DatameshPipelineManagerDataMeshFactV6().withId(UUID.randomUUID().toString());
        PipelineRequestContext failingContext = new PipelineRequestContext();
        failingContext.setDataMeshFactMessage(failingFact);
        contextPack.getPipelineRequestContextList().set(5, failingContext);

        when(dnpContext.transport().messages().publishFact(anyString(), any()))
                .thenReturn(Try.run(() -> {
                            System.out.println("Success");
                        }));
        when(dnpContext.transport().messages().publishFact(ProcessChainUtils.DATAMESH_FACT_MESSAGE_TYPE, failingFact))
                .thenReturn(Try.run(() -> {
                    throw new RuntimeException("Test exception");
                }));

        client.publishFactMessage(contextPack)
                .test()
                .assertSubscribed()
                .assertError(BadRequestException.class);
    }

    private void createMockContextPack() {
        if (contextPack != null) {
            return;
        }
        contextPack = new PipelineRequestContextPack();
        DatameshPipelineManagerDataMeshFactV6 factv4 = new DatameshPipelineManagerDataMeshFactV6()
                .withId(UUID.randomUUID().toString());
        List<PipelineRequestContext> list = new ArrayList<>();
        PipelineRequestContext context1 = new PipelineRequestContext();
        context1.setDataMeshFactMessage(factv4);
        PipelineRequestContext context2 = new PipelineRequestContext();
        context2.setDataMeshFactMessage(factv4);
        PipelineRequestContext context3 = new PipelineRequestContext();
        context3.setDataMeshFactMessage(factv4);
        PipelineRequestContext context4 = new PipelineRequestContext();
        context4.setDataMeshFactMessage(factv4);
        PipelineRequestContext context5 = new PipelineRequestContext();
        context5.setDataMeshFactMessage(factv4);
        PipelineRequestContext context6 = new PipelineRequestContext();
        context6.setDataMeshFactMessage(factv4);
        PipelineRequestContext context7 = new PipelineRequestContext();
        context7.setDataMeshFactMessage(factv4);
        PipelineRequestContext context8 = new PipelineRequestContext();
        context8.setDataMeshFactMessage(factv4);
        PipelineRequestContext context9 = new PipelineRequestContext();
        context9.setDataMeshFactMessage(factv4);
        PipelineRequestContext context10 = new PipelineRequestContext();
        context10.setDataMeshFactMessage(factv4);
        PipelineRequestContext context11 = new PipelineRequestContext();
        context11.setDataMeshFactMessage(factv4);
        PipelineRequestContext context12 = new PipelineRequestContext();
        context12.setDataMeshFactMessage(factv4);
        list.add(context1);
        list.add(context2);
        list.add(context3);
        list.add(context4);
        list.add(context5);
        list.add(context6);
        list.add(context7);
        list.add(context8);
        list.add(context9);
        list.add(context10);
        list.add(context11);
        list.add(context12);
        contextPack.setPipelineRequestContextList(list);
        contextPack.setContextLogger(logger);
    }
}
