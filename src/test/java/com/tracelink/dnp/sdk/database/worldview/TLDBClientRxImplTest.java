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
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.client.api.WorldviewDatabase;
import com.tracelink.wv.common.internal.communication.CommunicationChannelPool;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wv.server.server.NettyServer;
import com.tracelink.wv.server.server.WorldviewServer;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.Before;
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

    private ContextLogger logger = DnpLoggerFactory.builder(null).createLogger("TLDBClientRxImplTest");

    private Vertx vertx = Vertx.vertx();

    private final String APP_NAME = "TLDBClientRxImplTest";
    private final String DATASPACE = "default";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);

    private final String DOG_LUCENE_SCHEMA_ID = TLDBTestUtils.DOG_LUCENE_SCHEMA_ID;
    private final String DOG_LUCENE_WEIGHT_INDEX = TLDBTestUtils.DOG_LUCENE_WEIGHT_INDEX;

    private DbConfig dbConfig;
    private TLDBClientRx clientRx;
    private NettyServer nettyServer;

    @Before
    public void before() throws Exception {
        nettyServer = new NettyServer(vertx, WorldviewServer.instance());
        nettyServer.start();
        logger.info("TLDB server started.");

        dbConfig = DbConfig.builder()
                .setAppName(APP_NAME)
                .setDataspace(DATASPACE)
                .setDbName(DB_NAME)
                .build();

        clientRx = new TLDBClientRxImpl(vertx)
                .withDB(dbConfig.getDbName())
                .withAppName(dbConfig.getAppName())
                .withDSName(dbConfig.getDataspace());

        mockSchemasRepo();

        // Clear existing stale channels
        Whitebox.setInternalState(CommunicationChannelPool.class, "channels", new ConcurrentLinkedQueue());
    }

    @After
    public void after() {
        nettyServer.shutdown();
        closeAllAndDeleteDir();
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

    /**
     * Mock the action when TLDBClient is going to insert schemas
     * @throws Exception
     */
    private void mockSchemasRepo() throws Exception {
        SchemasRepo schemasRepo = SchemasRepo.getInstance(logger);
        schemasRepo = spy(schemasRepo);
        mockStatic(SchemasRepo.class);
        doReturn(schemasRepo).when(SchemasRepo.class, "getInstance", logger);

        List<String> schemas = Lists.newArrayList(
                ResourceUtils.loadResource("/schemas/tldb/wv:dnp-user-schema:v1.json"),
                ResourceUtils.loadResource("/schemas/tldb/wv:lucene:v1.json"));
        doReturn(schemas).when(schemasRepo).getListOfTypesAndRelationshipsSchemasForApp(dbConfig.getAppName());
    }

    @Test
    public void insertOnePositiveTest() {
        WriteResult writeResult = clientRx.insertOne(randomDnpUser(), mockWriteContext()).blockingGet();
        assertEquals(writeResult.documents().size(), 1);
    }

    @Test
    public void getOnePositiveTest() {
        // Write one record, retrieve PK for get request
        WriteResult writeResult = clientRx.insertOne(randomDnpUser(), mockWriteContext()).blockingGet();
        String key = writeResult.documents().get(0).primaryKey();

        // Try to get the records we just wrote
        ReadResult readResult = clientRx.getOne(key, mockReadContext()).blockingGet();

        assertEquals(readResult.documents().size(), 1);
    }

    @Test
    public void deleteOnePositiveTest() {
        // Write one record, retrieve PK for get request
        WriteResult writeResult = clientRx.insertOne(randomDnpUser(), mockWriteContext()).blockingGet();
        String key = writeResult.documents().get(0).primaryKey();

        // Try to get the records we just wrote
        ReadResult readResult = clientRx.getOne(key, mockReadContext()).blockingGet();
        assertEquals(readResult.documents().size(), 1);

        // Delete the record we just inserted
        DeleteResult deleteResult = clientRx.deleteOne(key, mockWriteContext()).blockingGet();
        assertEquals(deleteResult.keys().size(), 1);

        // Try to get the records we just deleted
        ReadResult readResultAfterDeletion = clientRx.getOne(key, mockReadContext()).blockingGet();
        assertEquals(readResultAfterDeletion.documents().size(), 0);
    }

    @Test
    public void saveOnePositiveTest() {
        String json = randomDnpUser();
        // Write one record, retrieve PK for get request. The dataVersion is 0.
        WriteResult writeResult = clientRx.insertOne(json, mockWriteContext()).blockingGet();
        String key = writeResult.documents().get(0).primaryKey();

        // Try to get the records we just wrote
        ReadResult readResult = clientRx.getOne(key, mockReadContext()).blockingGet();
        int version1 = getVersionFromReadResultPayload(readResult.documents().get(0).payload().get(), 1);
        assertEquals(readResult.documents().size(), 1);

        // Update the record we just inserted
        json = updateVersionByOne(json);
        WriteResult saveResult = clientRx.saveOne(json, mockWriteContext()).blockingGet();
        assertEquals(saveResult.documents().size(), 1);

        // Try to get the record we just updated
        ReadResult readResultAfterSave = clientRx.getOne(key, mockReadContext()).blockingGet();
        int version2 = getVersionFromReadResultPayload(readResultAfterSave.documents().get(0).payload().get(), 1);
        assertEquals(readResultAfterSave.documents().size(), 1);
        assertEquals(version2, version1 + 1);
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
        String json = randomDnpUser();
        // Write one record, retrieve PK.
        WriteResult writeResult1 = clientRx.insertOne(json, mockWriteContext()).blockingGet();
        String key = writeResult1.documents().get(0).primaryKey();

        // Update the record we just inserted
        json = json.replaceFirst("\"dataVersion\": 0", "\"dataVersion\": 1");
        WriteResult saveResult = clientRx.saveOne(json, mockWriteContext()).blockingGet();
        assertEquals(saveResult.documents().size(), 1);

        // Try to get the record we just updated
        ReadResult readResultAfterSave = clientRx.getOne(key, mockReadContext()).blockingGet();
        int version = getVersionFromReadResultPayload(readResultAfterSave.documents().get(0).payload().get(), 1);

        ReadResult readLatestResult = clientRx.getOneLatest(key, mockReadContext()).blockingGet();
        int versionFromReadLatest = getVersionFromReadResultPayload(
                readLatestResult.documents().get(0).payload().get(), 1);

        assertEquals(version, versionFromReadLatest);
    }

    @Test
    public void insertManyPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);
        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        assertEquals(writeResult.documents().size(), docs.size());
    }

    @Test
    public void getManyPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);

        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        assertEquals(writeResult.documents().size(), docs.size());
        List<String> keys = new ArrayList<>();
        writeResult.documents().stream().forEach(document -> keys.add(document.primaryKey()));

        // Get several records
        ReadResult readResult = clientRx.getMany(keys, mockReadContext()).blockingGet();
        assertEquals(readResult.documents().size(), 2);

        List<String> foundKeys = new ArrayList<>();
        readResult.documents().stream().forEach(document -> foundKeys.add(document.primaryKey().get()));

        assertTrue(sameValueKeys(keys, foundKeys));
    }

    @Test
    public void getManyAfterTransactionPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);

        WriteResult writeResult = clientRx.saveMany(docs, mockWriteContext()).blockingGet();
        List<String> keys = new ArrayList<>();
        writeResult.documents().stream().forEach(document -> keys.add(document.primaryKey()));

        // Get those records
        try {
            clientRx.getManyAfterTransaction(keys, writeResult.getDbTxId(), mockReadContext()).blockingGet();
            fail("getManyAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("getManyAfterTransaction is unsupported"));
        }
    }

    @Test
    public void getManyLatestPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);
        WriteResult writeResult1 = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        assertEquals(writeResult1.documents().size(), docs.size());

        // Get versions
        List<String> keys = new ArrayList<>();
        writeResult1.documents().stream().forEach(document -> keys.add(document.primaryKey()));
        List<Integer> versions1 = getVersions(keys);

        // Update docs and get updated versions
        List<String> updatedDocs = updateVersionByOne(docs);
        WriteResult writeResult2 = clientRx.saveMany(updatedDocs, mockWriteContext()).blockingGet();
        List<Integer> versions2 = getVersions(keys);

        ReadResult readLatestResult = clientRx.getManyLatest(keys, mockReadContext()).blockingGet();
        List<Integer> versions3 = readLatestResult.documents().stream()
                .map(document -> getVersionFromReadResultPayload(document.payload().get(), 1))
                .collect(Collectors.toList());

        assertTrue(versionsUpdatedCorrectly(versions2, versions3, 0));
    }

    @Test
    public void saveManyPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);
        WriteResult writeResult1 = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        assertEquals(writeResult1.documents().size(), docs.size());

        // Get versions
        List<String> keys = new ArrayList<>();
        writeResult1.documents().stream().forEach(document -> keys.add(document.primaryKey()));
        List<Integer> versions1 = getVersions(keys);

        // Update docs and get updated versions
        List<String> updatedDocs = updateVersionByOne(docs);
        WriteResult writeResult2 = clientRx.saveMany(updatedDocs, mockWriteContext()).blockingGet();
        List<Integer> versions2 = getVersions(keys);

        assertTrue(versionsUpdatedCorrectly(versions1, versions2, 1));
    }

    @Test
    public void deleteManyPositiveTest() {
        // Write several records
        List<String> docs = generateRandomDnpUsers(2);
        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);

        // Get those records
        ReadResult readResult = clientRx.getMany(keys, mockReadContext()).blockingGet();
        assertEquals(readResult.documents().size(), docs.size());
        List<String> foundKeys = new ArrayList<>();
        readResult.documents().stream().forEach(document -> foundKeys.add(document.primaryKey().get()));

        // Delete those records
        DeleteResult deleteResult = clientRx.deleteMany(keys, mockWriteContext()).blockingGet();

        // Get those records. They should be already deleted.
        ReadResult readResultAfterDeletion = clientRx.getMany(keys, mockReadContext()).blockingGet();
        assertEquals(readResultAfterDeletion.documents().size(), 0);
    }

    @Test
    public void scanPositiveTest() {
        int num = 7;
        List<String> docs = generateRandomDnpUsers(num);
        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        // Test scan from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = 3;
        String lastScanKey = null;
        ReadResult scanResult1 = clientRx.scan(lastScanKey, pageSize, mockReadContext()).blockingGet();
        List<String> scanKeys = getSortedPrimaryKeysFromReadResult(scanResult1);
        logger.info(Json.encodePrettily(scanKeys));
        assertEquals(pageSize, scanKeys.size());
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i), scanKeys.get(i));
        }
        lastScanKey = scanKeys.get(scanKeys.size() - 1);

        // Test scan from lastScanKey with pageSize < left matches. Should return the records [3, 4, 5].
        ReadResult scanResult2 = clientRx.scan(lastScanKey, pageSize, mockReadContext()).blockingGet();
        List<String> scanKeys2 = getSortedPrimaryKeysFromReadResult(scanResult2);
        assertEquals(pageSize, scanKeys2.size());
        logger.info(Json.encodePrettily(scanKeys2));
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i + pageSize), scanKeys2.get(i));
        }
        lastScanKey = scanKeys2.get(scanKeys2.size() - 1);

        // Test scan from lastScanKey with pageSize > left matches. Should return the records [6].
        ReadResult scanResult3 = clientRx.scan(lastScanKey, pageSize, mockReadContext()).blockingGet();
        List<String> scanKeys3 = getSortedPrimaryKeysFromReadResult(scanResult3);
        assertEquals(num - 2 * pageSize, scanKeys3.size());
        logger.info(Json.encodePrettily(scanKeys3));
        for (int i = 0; i < scanKeys3.size(); i++) {
            assertEquals(keys.get(i + 2 * pageSize), scanKeys3.get(i));
        }
    }

    @Test
    public void scanAfterTransactionPositiveTest() {
        int num = 7;
        List<String> docs = generateRandomDnpUsers(num);
        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        int pageSize = 3;
        String lastScanKey = null;
        try {
            clientRx.scanAfterTransaction(lastScanKey, pageSize,
                    (int) writeResult.getDbTxId(), mockReadContext()).blockingGet();
            fail("scanAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("scanAfterTransaction is unsupported"));
        }
    }

    @Test
    public void scanLatestPositiveTest() {
        int num = 7;
        List<String> docs = generateRandomDnpUsers(num);
        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        // Test scan from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = 3;
        String lastScanKey = null;
        ReadResult scanResult1 = clientRx.scanLatest(lastScanKey, pageSize, mockReadContext()).blockingGet();
        List<String> scanKeys = getSortedPrimaryKeysFromReadResult(scanResult1);
        logger.info(Json.encodePrettily(scanKeys));
        assertEquals(pageSize, scanKeys.size());
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i), scanKeys.get(i));
        }
        lastScanKey = scanKeys.get(scanKeys.size() - 1);

        // Test scan from lastScanKey with pageSize < left matches. Should return the records [3, 4, 5].
        ReadResult scanResult2 = clientRx.scanLatest(lastScanKey, pageSize, mockReadContext()).blockingGet();
        List<String> scanKeys2 = getSortedPrimaryKeysFromReadResult(scanResult2);
        assertEquals(pageSize, scanKeys2.size());
        logger.info(Json.encodePrettily(scanKeys2));
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i + pageSize), scanKeys2.get(i));
        }
        lastScanKey = scanKeys2.get(scanKeys2.size() - 1);

        // Test scan from lastScanKey with pageSize > left matches. Should return the records [6].
        ReadResult scanResult3 = clientRx.scanLatest(lastScanKey, pageSize, mockReadContext()).blockingGet();
        List<String> scanKeys3 = getSortedPrimaryKeysFromReadResult(scanResult3);
        assertEquals(num - 2 * pageSize, scanKeys3.size());
        logger.info(Json.encodePrettily(scanKeys3));
        for (int i = 0; i < scanKeys3.size(); i++) {
            assertEquals(keys.get(i + 2 * pageSize), scanKeys3.get(i));
        }
    }

    @Test
    public void queryNormalPositiveTest() {
        // This test is using a EQ query
        int num = 7;
        String name = "testUser";
        List<String> docs = generateRandomDnpUsersWithName(num, name);
        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        // Test query from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = 3;
        String pagingInfo = null;
        Query query = buildSimpleDnpUserNameEQQuery(name, pagingInfo, pageSize);
        ReadResult queryResult;
        List<String> queryKeys;
        queryResult = clientRx.query(query, mockReadContext()).blockingGet();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        logger.info(Json.encodePrettily(queryKeys));
        assertEquals(pageSize, queryKeys.size());
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i), queryKeys.get(i));
        }
        pagingInfo = queryResult.pagingInfo();

        // Test query with pagingInfo, pageSize < left matches. Should return the records [3, 4, 5].
        query.setPagingInfo(pagingInfo);
        queryResult = clientRx.query(query, mockReadContext()).blockingGet();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        assertEquals(pageSize, queryKeys.size());
        logger.info(Json.encodePrettily(queryKeys));
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i + pageSize), queryKeys.get(i));
        }
        pagingInfo = queryResult.pagingInfo();

        // Test query with pagingInfo, with pageSize > left matches. Should return the records [6].
        query.setPagingInfo(pagingInfo);
        queryResult = clientRx.query(query, mockReadContext()).blockingGet();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        assertEquals(num - 2 * pageSize, queryKeys.size());
        logger.info(Json.encodePrettily(queryKeys));
        for (int i = 0; i < queryKeys.size(); i++) {
            assertEquals(keys.get(i + 2 * pageSize), queryKeys.get(i));
        }
    }

    @Test
    public void queryLucenePositiveTest() {
        int num = 5;
        String name = "matcha";
        List<String> docs = generateRandomWeightDogLuceneWithName(num, name);
        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();

        // Test query from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = num;

        LinkedHashMap<String, SortField.SortFieldOrder> map = new LinkedHashMap<>();
        map.put(DOG_LUCENE_WEIGHT_INDEX, SortField.SortFieldOrder.ASCENDING);
        Query query = Filters.query(Filters.fts(DOG_LUCENE_SCHEMA_ID, name, new SortField(map)));

        ReadResult queryResult;
        List<String> queryKeys;
        queryResult = clientRx.query(query, mockReadContext()).blockingGet();
        queryKeys = queryResult.documents()
                .stream()
                .map(document -> document.primaryKey().get())
                .collect(Collectors.toList());
        List<String> queryDocs = queryResult.documents()
                .stream()
                .map(document -> document.payload().get())
                .collect(Collectors.toList());
        logger.info(Json.encode(docs));
        logger.info(Json.encode(queryDocs));

        assertEquals(pageSize, queryKeys.size());
    }

    @Test
    public void queryAfterTransactionPositiveTest() {
        int num = 7;
        String name = "testUser";
        List<String> docs = generateRandomDnpUsersWithName(num, name);
        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        // Test query from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = 3;
        String pagingInfo = null;
        Query query = buildSimpleDnpUserNameEQQuery(name, pagingInfo, pageSize);
        try {
            clientRx.queryAfterTransaction(query, writeResult.getDbTxId(), mockReadContext()).blockingGet();
            fail("queryAfterTransactionPositiveTest failed. Should throw a BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("queryAfterTransaction is unsupported."));
        }
    }

    @Test
    public void queryLatestPositiveTest() {
        int num = 7;
        String name = "testUser";
        List<String> docs = generateRandomDnpUsersWithName(num, name);
        WriteResult writeResult = clientRx.insertMany(docs, mockWriteContext()).blockingGet();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        // Test query from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = 3;
        String pagingInfo = null;
        Query query = buildSimpleDnpUserNameEQQuery(name, pagingInfo, pageSize);
        ReadResult queryResult;
        List<String> queryKeys;
        queryResult = clientRx.queryLatest(query, mockReadContext()).blockingGet();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        logger.info(Json.encodePrettily(queryKeys));
        assertEquals(pageSize, queryKeys.size());
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i), queryKeys.get(i));
        }
        pagingInfo = queryResult.pagingInfo();

        // Test query with pagingInfo, pageSize < left matches. Should return the records [3, 4, 5].
        query.setPagingInfo(pagingInfo);
        queryResult = clientRx.queryLatest(query, mockReadContext()).blockingGet();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        assertEquals(pageSize, queryKeys.size());
        logger.info(Json.encodePrettily(queryKeys));
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i + pageSize), queryKeys.get(i));
        }
        pagingInfo = queryResult.pagingInfo();

        // Test query with pagingInfo, with pageSize > left matches. Should return the records [6].
        query.setPagingInfo(pagingInfo);
        queryResult = clientRx.queryLatest(query, mockReadContext()).blockingGet();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        assertEquals(num - 2 * pageSize, queryKeys.size());
        logger.info(Json.encodePrettily(queryKeys));
        for (int i = 0; i < queryKeys.size(); i++) {
            assertEquals(keys.get(i + 2 * pageSize), queryKeys.get(i));
        }
    }

    @Test
    public void createWriteBatchPositiveTest() throws DnpException {
        assertTrue(clientRx.createWriteBatch() instanceof WriteBatch);
    }

    @Test
    public void batchWritePositiveTest() throws DnpException {
        int num = 10;
        WriteBatch batch = clientRx.createWriteBatch();
        batch.create(generateRandomDnpUsers(10));
        BatchWriteResult result = clientRx.batchWrite(batch, mockWriteContext()).blockingGet();
        List<String> keys = result.getDocuments().stream()
                .map(entry -> entry.primaryKey()).collect(Collectors.toList());
        assertEquals(result.getDocuments().size(), num);

        ReadResult scanResult = clientRx.scan(null, num, mockReadContext()).blockingGet();
        List<String> scanKeys = getSortedPrimaryKeysFromReadResult(scanResult);
        assertEquals(scanKeys.size(), num);
        assertTrue(sameValueKeys(keys, scanKeys));
    }

    @Test
    public void insertOneNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).insertOne(anyString(), any());
        String failureMessage = "Test failed. Expected to throw a mocked exception.";
        try {
            clientRx.insertOne(randomDnpUser(), mockWriteContext()).blockingGet();
            fail(failureMessage);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void saveOneNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).saveOne(anyString(), any());
        String failureMessage = "Test failed. Expected to throw a mocked exception.";
        try {
            clientRx.saveOne(randomDnpUser(), mockWriteContext()).blockingGet();
            fail(failureMessage);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void deleteOneNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).deleteOne(anyString(), any());
        String failureMessage = "Test failed. Expected to throw a mocked exception.";
        try {
            clientRx.deleteOne(randomDnpUser(), mockWriteContext()).blockingGet();
            fail(failureMessage);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void getOneNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).getOne(anyString(), any());
        try {
            clientRx.getOne(randomDnpUser(), mockReadContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void getOneLatestNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).getOne(anyString(), any());
        try {
            clientRx.getOne(randomDnpUser(), mockReadContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void insertManyNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).insertMany(any(), any());
        try {
            clientRx.insertMany(generateRandomDnpUsers(3), mockWriteContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void saveManyNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).saveMany(any(), any());
        try {
            clientRx.saveMany(generateRandomDnpUsers(3), mockWriteContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void deleteManyNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).saveMany(any(), any());
        try {
            clientRx.deleteMany(generateRandomDnpUsers(3), mockWriteContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void getManyNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).getMany(any(), any());
        try {
            clientRx.getMany(generateRandomDnpUsers(3), mockReadContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void getManyLatestNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).getMany(any(), any());
        try {
            clientRx.getManyLatest(generateRandomDnpUsers(3), mockReadContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void scanNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).scan(any(), anyInt(), any());
        try {
            clientRx.scan("", 0, mockReadContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void scanLatestNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).scan(any(), anyInt(), any());
        try {
            clientRx.scanLatest("", 0, mockReadContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void queryNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).query(any(), any());
        try {
            clientRx.query(Query.builder().build(), mockReadContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void queryLatestNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).query(any(), any());
        try {
            clientRx.queryLatest(Query.builder().build(), mockReadContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    @Test
    public void batchWriteNegativeTest() {
        WorldviewDatabase database = mockInternalDatabaseForClientRx();
        String errMsg = "Expected mocked failure";
        doReturn(Single.error(new Exception(errMsg))).when(database).saveMany(any(), any());
        try {
            clientRx.batchWrite(clientRx.createWriteBatch(), mockWriteContext()).blockingGet();
            fail("Test failed. Expected to throw a mocked exception.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(errMsg));
        }
    }

    private WorldviewDatabase mockInternalDatabaseForClientRx() {
        WorldviewDatabase database = mock(WorldviewDatabase.class);
        Whitebox.setInternalState(clientRx, "internalDatabase", database);
        return database;
    }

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
