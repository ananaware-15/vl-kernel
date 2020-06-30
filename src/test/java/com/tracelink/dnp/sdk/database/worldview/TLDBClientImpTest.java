package com.tracelink.dnp.sdk.database.worldview;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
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
import com.tracelink.dnp.sdk.context.worldview.TLDBClientImpl;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestClient;
import com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.ResourceUtils;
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
 * This class includes unit tests for TLDBClientImpl.java
 * It contains positive and negative test cases for TLDBClient APIs.
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({SchemasRepo.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLDBClientImpTest {

    private ContextLogger logger = DnpLoggerFactory.builder().createLogger("TLDBclientImplTest");

    private Vertx vertx = Vertx.vertx();

    private final String APP_NAME = "TLDBclientImplTest";
    private final String DATASPACE = "default";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);

    private final String DOG_LUCENE_SCHEMA_ID = TLDBTestUtils.DOG_LUCENE_SCHEMA_ID;
    private final String DOG_LUCENE_WEIGHT_INDEX = TLDBTestUtils.DOG_LUCENE_WEIGHT_INDEX;

    private DbConfig dbConfig;
    private TLDBClient client;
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

        client = new TLDBClientImpl(vertx)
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
        TLDBTestClient tldbTestClient = new TLDBTestClient(client);
        WriteResult writeResult = tldbTestClient.insertOne(randomDnpUser(), mockWriteContext());
        assertEquals(writeResult.documents().size(), 1);
//        WriteResult writeResult = client.insertOne(randomDnpUser(), mockWriteContext()).get();
//        assertEquals(writeResult.documents().size(), 1);
    }

    @Test
    public void getOnePositiveTest() {
        // Write one record, retrieve PK for get request
        WriteResult writeResult = client.insertOne(randomDnpUser(), mockWriteContext()).get();
        String key = writeResult.documents().get(0).primaryKey();

        // Try to get the records we just wrote
        ReadResult readResult = client.getOne(key, mockReadContext()).get();

        assertEquals(readResult.documents().size(), 1);
    }

    @Test
    public void deleteOnePositiveTest() {
        // Write one record, retrieve PK for get request
        WriteResult writeResult = client.insertOne(randomDnpUser(), mockWriteContext()).get();
        String key = writeResult.documents().get(0).primaryKey();

        // Try to get the records we just wrote
        ReadResult readResult = client.getOne(key, mockReadContext()).get();
        assertEquals(readResult.documents().size(), 1);

        // Delete the record we just inserted
        DeleteResult deleteResult = client.deleteOne(key, mockWriteContext()).get();
        assertEquals(deleteResult.keys().size(), 1);

        // Try to get the records we just deleted
        ReadResult readResultAfterDeletion = client.getOne(key, mockReadContext()).get();
        assertEquals(readResultAfterDeletion.documents().size(), 0);
    }

    @Test
    public void saveOnePositiveTest() {
        String json = randomDnpUser();
        // Write one record, retrieve PK for get request. The dataVersion is 0.
        WriteResult writeResult = client.insertOne(json, mockWriteContext()).get();
        String key = writeResult.documents().get(0).primaryKey();

        // Try to get the records we just wrote
        ReadResult readResult = client.getOne(key, mockReadContext()).get();
        int version1 = getVersionFromReadResultPayload(readResult.documents().get(0).payload().get(), 1);
        assertEquals(readResult.documents().size(), 1);

        // Update the record we just inserted
        json = updateVersionByOne(json);
        WriteResult saveResult = client.saveOne(json, mockWriteContext()).get();
        assertEquals(saveResult.documents().size(), 1);

        // Try to get the record we just updated
        ReadResult readResultAfterSave = client.getOne(key, mockReadContext()).get();
        int version2 = getVersionFromReadResultPayload(readResultAfterSave.documents().get(0).payload().get(), 1);
        assertEquals(readResultAfterSave.documents().size(), 1);
        assertEquals(version2, version1 + 1);
    }

    @Test
    public void getOneAfterTransactionPositiveTest() {
        String json = randomDnpUser();
        // Write one record, retrieve PK for get request. The dataVersion is 0.
        WriteResult writeResult = client.insertOne(json, mockWriteContext()).get();
        String key = writeResult.documents().get(0).primaryKey();

        try {
            client.getOneAfterTransaction(key, writeResult.getDbTxId(), mockReadContext()).get();
            fail("getOneAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("getOneAfterTransaction is unsupported"));
        }
    }

    @Test
    public void getOneLatestPositiveTest() {
        String json = randomDnpUser();
        // Write one record, retrieve PK.
        WriteResult writeResult1 = client.insertOne(json, mockWriteContext()).get();
        String key = writeResult1.documents().get(0).primaryKey();

        // Update the record we just inserted
        json = json.replaceFirst("\"dataVersion\": 0", "\"dataVersion\": 1");
        WriteResult saveResult = client.saveOne(json, mockWriteContext()).get();
        assertEquals(saveResult.documents().size(), 1);

        // Try to get the record we just updated
        ReadResult readResultAfterSave = client.getOne(key, mockReadContext()).get();
        int version = getVersionFromReadResultPayload(readResultAfterSave.documents().get(0).payload().get(), 1);

        ReadResult readLatestResult = client.getOneLatest(key, mockReadContext()).get();
        int versionFromReadLatest = getVersionFromReadResultPayload(
                readLatestResult.documents().get(0).payload().get(), 1);

        assertEquals(version, versionFromReadLatest);
    }

    @Test
    public void insertManyPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);
        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();
        assertEquals(writeResult.documents().size(), docs.size());
    }

    @Test
    public void getManyPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);

        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();
        assertEquals(writeResult.documents().size(), docs.size());
        List<String> keys = new ArrayList<>();
        writeResult.documents().stream().forEach(document -> keys.add(document.primaryKey()));

        // Get several records
        ReadResult readResult = client.getMany(keys, mockReadContext()).get();
        assertEquals(readResult.documents().size(), 2);

        List<String> foundKeys = new ArrayList<>();
        readResult.documents().stream().forEach(document -> foundKeys.add(document.primaryKey().get()));

        assertTrue(sameValueKeys(keys, foundKeys));
    }

    @Test
    public void getManyAfterTransactionPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);

        WriteResult writeResult = client.saveMany(docs, mockWriteContext()).get();
        List<String> keys = new ArrayList<>();
        writeResult.documents().stream().forEach(document -> keys.add(document.primaryKey()));

        // Get those records
        try {
            client.getManyAfterTransaction(keys, writeResult.getDbTxId(), mockReadContext()).get();
            fail("getManyAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("getManyAfterTransaction is unsupported"));
        }
    }

    @Test
    public void getManyLatestPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);
        WriteResult writeResult1 = client.insertMany(docs, mockWriteContext()).get();
        assertEquals(writeResult1.documents().size(), docs.size());

        // Get versions
        List<String> keys = new ArrayList<>();
        writeResult1.documents().stream().forEach(document -> keys.add(document.primaryKey()));
        List<Integer> versions1 = getVersions(keys);

        // Update docs and get updated versions
        List<String> updatedDocs = updateVersionByOne(docs);
        WriteResult writeResult2 = client.saveMany(updatedDocs, mockWriteContext()).get();
        List<Integer> versions2 = getVersions(keys);

        ReadResult readLatestResult = client.getManyLatest(keys, mockReadContext()).get();
        List<Integer> versions3 = readLatestResult.documents().stream()
                .map(document -> getVersionFromReadResultPayload(document.payload().get(), 1))
                .collect(Collectors.toList());

        assertTrue(versionsUpdatedCorrectly(versions2, versions3, 0));
    }

    @Test
    public void saveManyPositiveTest() {
        // Write several record
        List<String> docs = generateRandomDnpUsers(2);
        WriteResult writeResult1 = client.insertMany(docs, mockWriteContext()).get();
        assertEquals(writeResult1.documents().size(), docs.size());

        // Get versions
        List<String> keys = new ArrayList<>();
        writeResult1.documents().stream().forEach(document -> keys.add(document.primaryKey()));
        List<Integer> versions1 = getVersions(keys);

        // Update docs and get updated versions
        List<String> updatedDocs = updateVersionByOne(docs);
        WriteResult writeResult2 = client.saveMany(updatedDocs, mockWriteContext()).get();
        List<Integer> versions2 = getVersions(keys);

        assertTrue(versionsUpdatedCorrectly(versions1, versions2, 1));
    }

    @Test
    public void deleteManyPositiveTest() {
        // Write several records
        List<String> docs = generateRandomDnpUsers(2);
        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);

        // Get those records
        ReadResult readResult = client.getMany(keys, mockReadContext()).get();
        assertEquals(readResult.documents().size(), docs.size());
        List<String> foundKeys = new ArrayList<>();
        readResult.documents().stream().forEach(document -> foundKeys.add(document.primaryKey().get()));

        // Delete those records
        DeleteResult deleteResult = client.deleteMany(keys, mockWriteContext()).get();

        // Get those records. They should be already deleted.
        ReadResult readResultAfterDeletion = client.getMany(keys, mockReadContext()).get();
        assertEquals(readResultAfterDeletion.documents().size(), 0);
    }

    @Test
    public void scanPositiveTest() {
        int num = 7;
        List<String> docs = generateRandomDnpUsers(num);
        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        // Test scan from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = 3;
        String lastScanKey = null;
        ReadResult scanResult1 = client.scan(lastScanKey, pageSize, mockReadContext()).get();
        List<String> scanKeys = getSortedPrimaryKeysFromReadResult(scanResult1);
        logger.info(Json.encodePrettily(scanKeys));
        assertEquals(pageSize, scanKeys.size());
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i), scanKeys.get(i));
        }
        lastScanKey = scanKeys.get(scanKeys.size() - 1);

        // Test scan from lastScanKey with pageSize < left matches. Should return the records [3, 4, 5].
        ReadResult scanResult2 = client.scan(lastScanKey, pageSize, mockReadContext()).get();
        List<String> scanKeys2 = getSortedPrimaryKeysFromReadResult(scanResult2);
        assertEquals(pageSize, scanKeys2.size());
        logger.info(Json.encodePrettily(scanKeys2));
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i + pageSize), scanKeys2.get(i));
        }
        lastScanKey = scanKeys2.get(scanKeys2.size() - 1);

        // Test scan from lastScanKey with pageSize > left matches. Should return the records [6].
        ReadResult scanResult3 = client.scan(lastScanKey, pageSize, mockReadContext()).get();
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
        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        int pageSize = 3;
        String lastScanKey = null;
        try {
            client.scanAfterTransaction(lastScanKey, pageSize,
                    (int) writeResult.getDbTxId(), mockReadContext()).get();
            fail("scanAfterTransactionPositiveTest failed. Should throw BadRequestException.");
        } catch (Exception e) {
            assertTrue(e.getMessage().contains("scanAfterTransaction is unsupported"));
        }
    }

    @Test
    public void scanLatestPositiveTest() {
        int num = 7;
        List<String> docs = generateRandomDnpUsers(num);
        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        // Test scan from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = 3;
        String lastScanKey = null;
        ReadResult scanResult1 = client.scanLatest(lastScanKey, pageSize, mockReadContext()).get();
        List<String> scanKeys = getSortedPrimaryKeysFromReadResult(scanResult1);
        logger.info(Json.encodePrettily(scanKeys));
        assertEquals(pageSize, scanKeys.size());
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i), scanKeys.get(i));
        }
        lastScanKey = scanKeys.get(scanKeys.size() - 1);

        // Test scan from lastScanKey with pageSize < left matches. Should return the records [3, 4, 5].
        ReadResult scanResult2 = client.scanLatest(lastScanKey, pageSize, mockReadContext()).get();
        List<String> scanKeys2 = getSortedPrimaryKeysFromReadResult(scanResult2);
        assertEquals(pageSize, scanKeys2.size());
        logger.info(Json.encodePrettily(scanKeys2));
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i + pageSize), scanKeys2.get(i));
        }
        lastScanKey = scanKeys2.get(scanKeys2.size() - 1);

        // Test scan from lastScanKey with pageSize > left matches. Should return the records [6].
        ReadResult scanResult3 = client.scanLatest(lastScanKey, pageSize, mockReadContext()).get();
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
        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        // Test query from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = 3;
        String pagingInfo = null;
        Query query = buildSimpleDnpUserNameEQQuery(name, pagingInfo, pageSize);
        ReadResult queryResult;
        List<String> queryKeys;
        queryResult = client.query(query, mockReadContext()).get();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        logger.info(Json.encodePrettily(queryKeys));
        assertEquals(pageSize, queryKeys.size());
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i), queryKeys.get(i));
        }
        pagingInfo = queryResult.pagingInfo();

        // Test query with pagingInfo, pageSize < left matches. Should return the records [3, 4, 5].
        query.setPagingInfo(pagingInfo);
        queryResult = client.query(query, mockReadContext()).get();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        assertEquals(pageSize, queryKeys.size());
        logger.info(Json.encodePrettily(queryKeys));
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i + pageSize), queryKeys.get(i));
        }
        pagingInfo = queryResult.pagingInfo();

        // Test query with pagingInfo, with pageSize > left matches. Should return the records [6].
        query.setPagingInfo(pagingInfo);
        queryResult = client.query(query, mockReadContext()).get();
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
        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();

        // Test query from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = num;

        LinkedHashMap<String, SortField.SortFieldOrder> map = new LinkedHashMap<>();
        map.put(DOG_LUCENE_WEIGHT_INDEX, SortField.SortFieldOrder.ASCENDING);
        Query query = Filters.query(Filters.fts(DOG_LUCENE_SCHEMA_ID, name, new SortField(map)));

        ReadResult queryResult;
        List<String> queryKeys;
        queryResult = client.query(query, mockReadContext()).get();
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
        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        // Test query from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = 3;
        String pagingInfo = null;
        Query query = buildSimpleDnpUserNameEQQuery(name, pagingInfo, pageSize);
        try {
            client.queryAfterTransaction(query, writeResult.getDbTxId(), mockReadContext()).get();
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
        WriteResult writeResult = client.insertMany(docs, mockWriteContext()).get();
        List<String> keys = getSortedPrimaryKeysFromWriteResult(writeResult);
        logger.info(Json.encodePrettily(keys));

        // Test query from start with pageSize < total matches. Should return the first records [0, 1, 2].
        int pageSize = 3;
        String pagingInfo = null;
        Query query = buildSimpleDnpUserNameEQQuery(name, pagingInfo, pageSize);
        ReadResult queryResult;
        List<String> queryKeys;
        queryResult = client.queryLatest(query, mockReadContext()).get();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        logger.info(Json.encodePrettily(queryKeys));
        assertEquals(pageSize, queryKeys.size());
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i), queryKeys.get(i));
        }
        pagingInfo = queryResult.pagingInfo();

        // Test query with pagingInfo, pageSize < left matches. Should return the records [3, 4, 5].
        query.setPagingInfo(pagingInfo);
        queryResult = client.queryLatest(query, mockReadContext()).get();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        assertEquals(pageSize, queryKeys.size());
        logger.info(Json.encodePrettily(queryKeys));
        for (int i = 0; i < pageSize; i++) {
            assertEquals(keys.get(i + pageSize), queryKeys.get(i));
        }
        pagingInfo = queryResult.pagingInfo();

        // Test query with pagingInfo, with pageSize > left matches. Should return the records [6].
        query.setPagingInfo(pagingInfo);
        queryResult = client.queryLatest(query, mockReadContext()).get();
        queryKeys = getSortedPrimaryKeysFromReadResult(queryResult);
        assertEquals(num - 2 * pageSize, queryKeys.size());
        logger.info(Json.encodePrettily(queryKeys));
        for (int i = 0; i < queryKeys.size(); i++) {
            assertEquals(keys.get(i + 2 * pageSize), queryKeys.get(i));
        }
    }

    @Test
    public void createWriteBatchPositiveTest() throws DnpException {
        assertTrue(client.createWriteBatch() instanceof WriteBatch);
    }

    @Test
    public void batchWritePositiveTest() throws DnpException {
        int num = 10;
        WriteBatch batch = client.createWriteBatch();
        batch.create(generateRandomDnpUsers(10));
        BatchWriteResult result = client.batchWrite(batch, mockWriteContext()).get();
        List<String> keys = result.getDocuments().stream()
                .map(entry -> entry.primaryKey()).collect(Collectors.toList());
        assertEquals(result.getDocuments().size(), num);

        ReadResult scanResult = client.scan(null, num, mockReadContext()).get();
        List<String> scanKeys = getSortedPrimaryKeysFromReadResult(scanResult);
        assertEquals(scanKeys.size(), num);
        assertTrue(sameValueKeys(keys, scanKeys));
    }

//    @Test
//    public void insertOneNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).insertOne(anyString(), any());
//        String failureMessage = "Test failed. Expected to throw a mocked exception.";
//        try {
//            client.insertOne(randomDnpUser(), mockWriteContext()).get();
//            fail(failureMessage);
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void saveOneNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).saveOne(anyString(), any());
//        String failureMessage = "Test failed. Expected to throw a mocked exception.";
//        try {
//            client.saveOne(randomDnpUser(), mockWriteContext()).get();
//            fail(failureMessage);
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void deleteOneNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).deleteOne(anyString(), any());
//        String failureMessage = "Test failed. Expected to throw a mocked exception.";
//        try {
//            client.deleteOne(randomDnpUser(), mockWriteContext()).get();
//            fail(failureMessage);
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void getOneNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).getOne(anyString(), any());
//        try {
//            client.getOne(randomDnpUser(), mockReadContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void getOneLatestNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).getOne(anyString(), any());
//        try {
//            client.getOne(randomDnpUser(), mockReadContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void insertManyNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).insertMany(any(), any());
//        try {
//            client.insertMany(generateRandomDnpUsers(3), mockWriteContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void saveManyNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).saveMany(any(), any());
//        try {
//            client.saveMany(generateRandomDnpUsers(3), mockWriteContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void deleteManyNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).saveMany(any(), any());
//        try {
//            client.deleteMany(generateRandomDnpUsers(3), mockWriteContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void getManyNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).getMany(any(), any());
//        try {
//            client.getMany(generateRandomDnpUsers(3), mockReadContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void getManyLatestNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).getMany(any(), any());
//        try {
//            client.getManyLatest(generateRandomDnpUsers(3), mockReadContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void scanNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).scan(any(), anyInt(), any());
//        try {
//            client.scan("", 0, mockReadContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void scanLatestNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).scan(any(), anyInt(), any());
//        try {
//            client.scanLatest("", 0, mockReadContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void queryNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).query(any(), any());
//        try {
//            client.query(Query.builder().build(), mockReadContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void queryLatestNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).query(any(), any());
//        try {
//            client.queryLatest(Query.builder().build(), mockReadContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    @Test
//    public void batchWriteNegativeTest() {
//        WorldviewDatabase database = mockInternalDatabaseForClient();
//        String errMsg = "Expected mocked failure";
//        doReturn(Single.error(new Exception(errMsg))).when(database).saveMany(any(), any());
//        try {
//            client.batchWrite(client.createWriteBatch(), mockWriteContext()).get();
//            fail("Test failed. Expected to throw a mocked exception.");
//        } catch (Exception e) {
//            assertTrue(e.getMessage().contains(errMsg));
//        }
//    }
//
//    private WorldviewDatabase mockInternalDatabaseForClient() {
//        WorldviewDatabase database = mock(WorldviewDatabase.class);
//        Whitebox.setInternalState(client, "internalDatabase", database);
//        return database;
//    }

    /**
     * Get versions of a list of documents which having the input keys
     * @param keys of the documents
     * @return versions of the documents
     */
    public List<Integer> getVersions(List<String> keys) {
        ReadResult readResult = client.getMany(keys, mockReadContext()).get();
        assertEquals(readResult.documents().size(), 2);

        List<String> foundKeys = new ArrayList<>();
        readResult.documents().stream().forEach(document -> foundKeys.add(document.primaryKey().get()));
        assertTrue(sameValueKeys(keys, foundKeys));

        return readResult.documents().stream()
                .map(document -> getVersionFromReadResultPayload(document.payload().get(), 1))
                .collect(Collectors.toList());
    }

}
