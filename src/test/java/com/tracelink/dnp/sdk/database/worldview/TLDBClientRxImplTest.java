package com.tracelink.dnp.sdk.database.worldview;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Filters;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.SortField;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxTestImp;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import com.tracelink.wv.common.internal.communication.CommunicationChannelPool;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wv.common.util.Guid;
import com.tracelink.wv.server.server.NettyServer;
import com.tracelink.wv.server.server.WorldviewServer;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.buildSimpleDnpUserNameEQQuery;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.closeAllAndDeleteDir;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.generateRandomDnpUsers;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.generateRandomDnpUsersWithName;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.generateRandomWeightDogLuceneWithName;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.getSortedPrimaryKeysFromReadResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.getSortedPrimaryKeysFromWriteResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.getVersionFromReadResultPayload;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.randomDnpUser;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.sameValueKeys;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.updateVersionByOne;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.versionsUpdatedCorrectly;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxTestImp.assertTargetDeleteBatchResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxTestImp.assertTargetDeleteResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxTestImp.assertTargetReadResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxTestImp.assertTargetWriteBatchResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxTestImp.assertTargetWriteResult;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxTestImp.randomKey;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxTestImp.randomKeys;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.doReturn;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;

// TODO: add test case for getOneAfterTransaction() after it got implemented
// TODO: add test case for getManyAfterTransaction() after it got implemented
// TODO: add test case for scanAfterTransaction() after it got implemented
// TODO: add test case for queryAfterTransaction() after it got implemented
/**
 * This class includes unit tests for TLDBClientRxImpl.java
 * It contains positive and negative test cases for TLDBClientRx APIs.
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({SchemasRepo.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLDBClientRxImplTest {

    private ContextLogger logger = DnpLoggerFactory.builder().createLogger("TLDBClientRxImplTest");

    private Vertx vertx = Vertx.vertx();

    private final String APP_NAME = "TLDBClientRxImplTest";
    private final String DATASPACE = "default";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);

    private DbConfig dbConfig;
    private TLDBClientRx clientRx;
    private TLDatabaseRx internalTLDB = new TLDatabaseRxTestImp();

    @Before
    public void before() {

        dbConfig = DbConfig.builder()
                .setAppName(APP_NAME)
                .setDataspace(DATASPACE)
                .setDbName(DB_NAME)
                .build();

        clientRx = new TLDBClientRxImpl(vertx)
                .withDB(dbConfig.getDbName())
                .withAppName(dbConfig.getAppName())
                .withDSName(dbConfig.getDataspace());

        Whitebox.setInternalState(clientRx, "internalDatabase", internalTLDB);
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
        WriteResult writeResult = clientRx.insertOne(randomDnpUser(), mockWriteContext()).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxTestImp.MOCKING_WRITE_RESULT);
    }

    @Test
    public void getOnePositiveTest() {
        ReadResult readResult = clientRx.getOne(randomKey(), mockReadContext()).blockingGet();
        assertTargetReadResult(readResult, TLDatabaseRxTestImp.MOCKING_READ_RESULT);
    }

    @Test
    public void deleteOnePositiveTest() {
        DeleteResult deleteResult = clientRx.deleteOne(randomKey(), mockWriteContext()).blockingGet();
        assertTargetDeleteResult(deleteResult, TLDatabaseRxTestImp.MOCKING_DELETE_RESULT);
    }

    @Test
    public void saveOnePositiveTest() {
        WriteResult writeResult = clientRx.insertOne(randomKey(), mockWriteContext()).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxTestImp.MOCKING_WRITE_RESULT);
    }

    @Test
    public void getOneAfterTransactionPositiveTest() {
        String json = randomDnpUser();
        // Write one record, retrieve PK for get request. The dataVersion is 0.
        WriteResult writeResult = clientRx.insertOne(json, mockWriteContext()).blockingGet();
        String key = writeResult.documents().get(0).primaryKey();

        try {
            clientRx.getOneAfterTransaction(key, writeResult.getDbTxId(), mockReadContext()).blockingGet();
            fail("getOneAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("getOneAfterTransaction is unsupported"));
        }
    }

    @Test
    public void getOneLatestPositiveTest() {
        ReadResult readLatestResult = clientRx.getOneLatest(randomKey(), mockReadContext()).blockingGet();
        assertTargetReadResult(readLatestResult, TLDatabaseRxTestImp.MOCKING_READ_RESULT);
    }

    @Test
    public void insertManyPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);
        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        assertTargetWriteResult(writeResult, TLDatabaseRxTestImp.MOCKING_MULTIPLE_WRITE_RESULT);
    }

    @Test
    public void getManyPositiveTest() {
        ReadResult readResult = clientRx.getMany(randomKeys(2), mockReadContext()).blockingGet();
        assertTargetReadResult(readResult, TLDatabaseRxTestImp.MOCKING_MULTIPLE_READ_RESULT);
    }

    @Test
    public void getManyAfterTransactionPositiveTest() {
        // Get those records
        try {
            clientRx.getManyAfterTransaction(randomKeys(2), 1, mockReadContext()).blockingGet();
            fail("getManyAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("getManyAfterTransaction is unsupported"));
        }
    }

    @Test
    public void getManyLatestPositiveTest() {
        ReadResult readLatestResult = clientRx.getManyLatest(randomKeys(2), mockReadContext()).blockingGet();
        assertTargetReadResult(readLatestResult, TLDatabaseRxTestImp.MOCKING_MULTIPLE_READ_RESULT);
    }

    @Test
    public void saveManyPositiveTest() {
        WriteResult writeResult = clientRx.saveMany(generateRandomDnpUsers(2), mockWriteContext()).blockingGet();
        assertTargetWriteBatchResult(writeResult, TLDatabaseRxTestImp.MOCKING_BATCH_WRITE_RESULT);
    }

    @Test
    public void deleteManyPositiveTest() {
        DeleteResult deleteResult = clientRx.deleteMany(randomKeys(2), mockWriteContext()).blockingGet();
        assertTargetDeleteBatchResult(deleteResult, TLDatabaseRxTestImp.MOCKING_BATCH_WRITE_RESULT);
    }

    @Test
    public void scanPositiveTest() {
        ReadResult scanResult = clientRx.scan(randomKey(), 10, mockReadContext()).blockingGet();
        assertTargetReadResult(scanResult, TLDatabaseRxTestImp.MOCKING_SCAN_RESULT);
    }

    @Test
    public void scanAfterTransactionPositiveTest() {
        try {
            clientRx.scanAfterTransaction(randomKey(), 10, 1, mockReadContext()).blockingGet();
            fail("scanAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("scanAfterTransaction is unsupported"));
        }
    }

    @Test
    public void scanLatestPositiveTest() {
        ReadResult scanResult = clientRx.scanLatest(randomKey(), 10, mockReadContext()).blockingGet();
        assertTargetReadResult(scanResult, TLDatabaseRxTestImp.MOCKING_SCAN_RESULT);
    }

    @Test
    public void queryNormalPositiveTest() {
        Query query = buildSimpleDnpUserNameEQQuery("testUser", "", 10);
        ReadResult queryResult = clientRx.query(query, mockReadContext()).blockingGet();
        assertTargetReadResult(queryResult, TLDatabaseRxTestImp.MOCKING_QUERY_RESULT);
    }

    @Test
    public void queryAfterTransactionPositiveTest() {
        Query query = buildSimpleDnpUserNameEQQuery("test", "", 10);
        try {
            clientRx.queryAfterTransaction(query, 1, mockReadContext()).blockingGet();
            fail("queryAfterTransactionPositiveTest failed. Should throw a BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("queryAfterTransaction is unsupported."));
        }
    }

    @Test
    public void queryLatestPositiveTest() {
        Query query = buildSimpleDnpUserNameEQQuery("test", "", 10);
        ReadResult queryResult = clientRx.queryLatest(query, mockReadContext()).blockingGet();
        assertTargetReadResult(queryResult, TLDatabaseRxTestImp.MOCKING_QUERY_RESULT);
    }

    @Test
    public void createWriteBatchPositiveTest() throws DnpException {
        assertTrue(clientRx.createWriteBatch() instanceof WriteBatch);
    }

    // TODO zwang now: remove ignore, fix bug in WriteBatchImp
    @Ignore
    @Test
    public void batchWritePositiveTest() throws DnpException {
        WriteBatch batch = clientRx.createWriteBatch();
        batch.create(generateRandomDnpUsers(10));
        BatchWriteResult result = clientRx.batchWrite(batch, mockWriteContext()).blockingGet();
        assertTargetWriteResult(result, TLDatabaseRxTestImp.MOCKING_BATCH_WRITE_RESULT);
    }

//    @Test
//    public void insertOneNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).insertOne(anyString(), any());
//        String failureMessage = "Test failed. Expected to throw a mocked exception.";
//        try {
//            clientRx.insertOne(randomDnpUser(), mockWriteContext()).blockingGet();
//            fail(failureMessage);
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void saveOneNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).saveOne(anyString(), any());
//        String failureMessage = "Test failed. Expected to throw a mocked exception.";
//        try {
//            clientRx.saveOne(randomDnpUser(), mockWriteContext()).blockingGet();
//            fail(failureMessage);
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void deleteOneNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).deleteOne(anyString(), any());
//        String failureMessage = "Test failed. Expected to throw a mocked exception.";
//        try {
//            clientRx.deleteOne(randomDnpUser(), mockWriteContext()).blockingGet();
//            fail(failureMessage);
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void getOneNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).getOne(anyString(), any());
//        try {
//            clientRx.getOne(randomDnpUser(), mockReadContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void getOneLatestNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).getOne(anyString(), any());
//        try {
//            clientRx.getOne(randomDnpUser(), mockReadContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void insertManyNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).insertMany(any(), any());
//        try {
//            clientRx.insertMany(generateRandomDnpUsers(3), mockWriteContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void saveManyNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).saveMany(any(), any());
//        try {
//            clientRx.saveMany(generateRandomDnpUsers(3), mockWriteContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void deleteManyNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).saveMany(any(), any());
//        try {
//            clientRx.deleteMany(generateRandomDnpUsers(3), mockWriteContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void getManyNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).getMany(any(), any());
//        try {
//            clientRx.getMany(generateRandomDnpUsers(3), mockReadContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void getManyLatestNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).getMany(any(), any());
//        try {
//            clientRx.getManyLatest(generateRandomDnpUsers(3), mockReadContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void scanNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).scan(any(), anyInt(), any());
//        try {
//            clientRx.scan("", 0, mockReadContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void scanLatestNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).scan(any(), anyInt(), any());
//        try {
//            clientRx.scanLatest("", 0, mockReadContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void queryNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).query(any(), any());
//        try {
//            clientRx.query(Query.builder().build(), mockReadContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void queryLatestNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).query(any(), any());
//        try {
//            clientRx.queryLatest(Query.builder().build(), mockReadContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void batchWriteNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClientRx();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).saveMany(any(), any());
//        try {
//            clientRx.batchWrite(clientRx.createWriteBatch(), mockWriteContext()).blockingGet();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    private WorldviewDatabase mockInternalDatabaseForClientRx() {
//        WorldviewDatabase database = mock(WorldviewDatabase.class);
//        Whitebox.setInternalState(clientRx, "internalDatabase", database);
//        return database;
//    }

    /**
     * Get versions of a list of documents which having the input keys
     * @param keys of the documents
     * @return versions of the documents
     */
    public List<Integer> getVersions(List<String> keys) {
        ReadResult readResult = clientRx.getMany(keys, mockReadContext()).blockingGet();
        assertEquals(readResult.documents().size(), 2);

        List<String> foundKeys = new ArrayList<>();
        readResult.documents().stream().forEach(document -> foundKeys.add(document.primaryKey().get()));
        assertTrue(sameValueKeys(keys, foundKeys));

        return readResult.documents().stream()
                .map(document -> getVersionFromReadResultPayload(document.payload().get(), 1))
                .collect(Collectors.toList());
    }

}
