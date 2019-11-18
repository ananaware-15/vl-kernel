package com.tracelink.dnp.sdk.database.worldview;

import com.tracelink.dnp.api.database.context.ReadContext;
import com.tracelink.dnp.api.database.context.WriteContext;
import com.tracelink.dnp.api.database.result.ReadResult;
import com.tracelink.dnp.api.database.result.WriteResult;
import com.tracelink.dnp.sdk.database.hazelcast.HazelcastWorldviewDatabaseImpl;
import com.tracelink.dnp.sdk.database.worldview.util.HazelcastTestCLient;
import com.tracelink.dnp.sdk.database.worldview.util.HazelcastUtilsLocalImpl;
import com.tracelink.dnp.sdk.database.worldview.util.JsonProcessor;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.exception.WvReadException;
import com.tracelink.wv.client.exception.WvWriteException;
import io.reactivex.Single;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.ext.unit.TestContext;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.FixMethodOrder;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.MethodSorters;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.tracelink.wv.client.exception.WvReadException.Code.VALIDATION_ERROR;
import static com.tracelink.wv.client.exception.WvWriteException.Code.FIELD_NON_EXIST;
import static com.tracelink.wv.client.exception.WvWriteException.Code.OPTIMISTIC_LOCK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@RunWith(VertxUnitRunner.class)
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
@Ignore
public class WorldviewDatabaseHazelcastTest {

    private static final Logger logger = LoggerFactory.getLogger(WorldviewDatabaseHazelcastTest.class);
    private static final JsonProcessor jsonProcessor = new JsonProcessor();

    private Vertx vertx;
    private HazelcastTestCLient hazelcastTestCLient;
    private HazelcastUtilsLocalImpl hazelcastUtilsLocal;
    HazelcastWorldviewDatabaseImpl worldviewDatabase;
    final String DB_NAME = "testDB";

    @Before
    public void setup() {
        vertx = Vertx.vertx();
        hazelcastTestCLient = new HazelcastTestCLient(vertx);
        hazelcastUtilsLocal = new HazelcastUtilsLocalImpl(vertx);
        hazelcastTestCLient.setHazelcastUtils(hazelcastUtilsLocal);
        hazelcastTestCLient.createDb(DB_NAME);

        worldviewDatabase = new HazelcastWorldviewDatabaseImpl(vertx);
        worldviewDatabase.setInternalDatabase(hazelcastTestCLient.getDb(DB_NAME).get());
    }

    @After
    public void finish(TestContext testContext) {
        vertx.close(testContext.asyncAssertSuccess());
        hazelcastUtilsLocal.shutdownHazelcastInstance();
    }

    public interface CheckedAsyncFunction<T, U, V> {
        Single<Try<V>> accept(T subject, U params);
    }

    private <T, V, U> Try<V> trySingleOpTest(T parameter, U context, CheckedAsyncFunction<T, U, V> fx) {
        var events = fx.accept(parameter, context)
                .test()
                .awaitDone(30, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertNoTimeout()
                .assertValueCount(1)
                .getEvents();


        var result = events.stream()
                .filter(x -> x.size() > 0)
                .filter(x -> x.get(0) instanceof Try)
                .peek(list -> assertEquals("Should be one result", 1, list.size()))
                .map(list -> list.get(0))
                .map(Try.class::cast)
                .findAny();


        assertTrue("Must have result", result.isPresent());

        return result.get();
    }

    private <T, U, V> V singleOpTest(T parameter, U context, Class<V> returnType, CheckedAsyncFunction<T, U, V> fx) {
        return trySingleOpTest(parameter, context, fx)
                .filter(returnType::isInstance)
                .map(returnType::cast)
                .get();
    }

    @Test
    public void insertOneTest() {

        String randomId = UUID.randomUUID().toString();
        String jsonBody = "{\n" +
                "               \"id\": \"" + randomId + "\", \n" +
                "               \"schemaId\": \"schema0\", \n" +
                "               \"schemaVersion\": 1, \n" +
                "               \"country\": \"US\" \n" +
                "           }";
        String expectedPk = "schema0#" + randomId;

//        Single<Try<WriteResult>> writeResultSingle = worldviewDatabase
//                .insertOne(jsonBody);
//
//        var events = writeResultSingle
//                .filter(Try::isSuccess)
//                .map(Try::get)
//                .test()
//                .awaitDone(30, TimeUnit.SECONDS)
//                .assertNoErrors()
//                .assertNoTimeout()
//                .assertValueCount(1)
//                .getEvents();
//
//        Optional<WriteResult> result = events.stream()
//                .filter(x -> x.size() > 0)
//                .filter(x -> x.get(0) instanceof WriteResult)
//                .peek(list -> assertEquals("Should be one result", 1, list.size()))
//                .map(list -> list.get(0))
//                .map(item -> (WriteResult) item)
//                .findAny();
//
//
//        assertTrue("Must have result", result.isPresent());

        WriteContext writeContext = WriteContext.builder().build();
        WriteResult writeResult = singleOpTest(jsonBody, writeContext, WriteResult.class, worldviewDatabase::insertOne);

        writeResult.entries().forEach( entry -> {
            logger.info("PK: " + entry.primaryKey() + "\n" +
                    "Payload: " + entry.payload());
            assertEquals(expectedPk, entry.primaryKey());
            assertEquals(jsonProcessor.toJson(jsonBody), entry.payload().trim());
        });
    }

    @Test
    public void insertOneDuplicateTest() {

        /**
         * Insert a record with id: randomId
         */
        String randomId = UUID.randomUUID().toString();
        String jsonBody = "{\n" +
                "               \"id\": \"" + randomId + "\",\n" +
                "               \"schemaId\": \"schema0\",\n" +
                "               \"schemaVersion\": 1,\n" +
                "               \"country\": \"US\"\n" +
                "           }";

        String expectedPk = "schema0#" + randomId;

        WriteContext writeContext = WriteContext.builder().build();
        WriteResult writeResult = singleOpTest(jsonBody, writeContext, WriteResult.class, worldviewDatabase::insertOne);

        writeResult.entries().forEach( entry -> {
            logger.info("PK: " + entry.primaryKey() + "\n" +
                    "Payload: " + entry.payload());
            assertEquals(expectedPk, entry.primaryKey());
            assertEquals(jsonProcessor.toJson(jsonBody), entry.payload().trim());
        });

        /**
         * Insert a record with the same id. Thus a duplicate record.
         */
        String jsonBodyDup = "{\n" +
                "                   \"id\": \"" + randomId + "\",\n" +
                "                   \"schemaId\": \"schema0\",\n" +
                "                   \"schemaVersion\": 1,\n" +
                "                   \"country\": \"CN\"\n" +
                "               }";

        trySingleOpTest(jsonBodyDup, writeContext, worldviewDatabase::insertOne)
                .onSuccess( res -> {
                    logger.error("Duplicate record is inserted. Test failed.");
                    assertNull(res);
                }).onFailure( err -> {
                    logger.info("Fail on insrtOne() with duplicate record. Test passed.");
                    logger.info("Error message: {}", err.getMessage());
                    assertNotNull(err);
                    assertTrue(err instanceof WvWriteException);
                    assertEquals(((WvWriteException) err).getCode(), OPTIMISTIC_LOCK);
                });
    }

    @Test
    public void insertOneWIthoutSchemaOrVersionTest() {

        /**
         * insertOne() record without schemaId, schemaVersion.
         */
        String randomId = UUID.randomUUID().toString();

        String jsonBody = "{\n" +
                "               \"id\": \"" + randomId + "\",\n" +
                "               \"country\": \"US\"\n" +
                "           }";

        WriteContext writeContext = WriteContext.builder().build();
        trySingleOpTest(jsonBody, writeContext, worldviewDatabase::insertOne)
                .onSuccess( success -> {
                    logger.error("Record without schemaId or SchemaVersion is inserted. Test failed.");
                    assertNull(success);
                }).onFailure( err -> {
                    logger.info("Fail on insrtOne() with record which has no schemaId or schemaVersion. Test passed.");
                    logger.info("Error message: {}", err.getMessage());
                    assertNotNull(err);
                    assertTrue(err instanceof WvWriteException);
                    assertEquals(((WvWriteException) err).getCode(), FIELD_NON_EXIST);
                    assertTrue(err.getMessage().contains("Schema ID and Schema Version not found in payload."));
                });

        /**
         * insertOne() record with schemaId, without schemaVersion.
         */
        randomId = UUID.randomUUID().toString();

        jsonBody = "{\n" +
                "        \"id\": \"" + randomId + "\",\n" +
                "        \"schemaId\": \"schema0\",\n" +
                "        \"country\": \"US\"\n" +
                "    }";

        trySingleOpTest(jsonBody, writeContext, worldviewDatabase::insertOne)
                .onSuccess( success -> {
                    logger.error("Record without SchemaVersion is inserted. Test failed.");
                    assertNull(success);
                }).onFailure( err -> {
                    logger.info("Fail on insrtOne() with record which has no schemaVersion. Test passed.");
                    logger.info("Error message: {}", err.getMessage());
                    assertNotNull(err);
                    assertTrue(err instanceof WvWriteException);
                    assertEquals(((WvWriteException) err).getCode(), FIELD_NON_EXIST);
                    assertTrue(err.getMessage().contains("Schema Version not found in payload."));
                });

        /**
         * insertOne() record with schemaVersion, without schemaId.
         */
        randomId = UUID.randomUUID().toString();

        jsonBody = "{\n" +
                "        \"id\": \"" + randomId + "\",\n" +
                "        \"schemaVersion\": 1,\n" +
                "        \"country\": \"US\"\n" +
                "    }";

        trySingleOpTest(jsonBody, writeContext, worldviewDatabase::insertOne)
                .onSuccess( success -> {
                    logger.error("Record without SchemaId is inserted. Test failed.");
                    assertNull(success);
                }).onFailure( err -> {
                    logger.info("Fail on insrtOne() with record which has no schemaId. Test passed.");
                    logger.info("Error message: {}", err.getMessage());
                    assertNotNull(err);
                    assertTrue(err instanceof WvWriteException);
                    assertEquals(((WvWriteException) err).getCode(), FIELD_NON_EXIST);
                    assertTrue(err.getMessage().contains("Schema ID not found in payload."));
                });
    }

    @Test
    public void insertOneWithoutIdTest() {

        /**
         * insertOne() record without id.
         */
        String jsonBody = "{\n" +
                "               \"schemaId\": \"schemaNoId\",\n" +
                "               \"schemaVersion\": 1,\n" +
                "               \"country\": \"US\"\n" +
                "           }";

        String expectedPkPrefix = "schemaNoId#";
        WriteContext writeContext = WriteContext.builder().build();

        WriteResult writeResult = singleOpTest(jsonBody, writeContext, WriteResult.class, worldviewDatabase::insertOne);

        writeResult
                .entries()
                .forEach(entry ->
                {
                    logger.info("PK: " + entry.primaryKey() + "\n" +
                            "Payload: " + entry.payload());
                    assertTrue(entry.primaryKey().startsWith(expectedPkPrefix));
                    assertEquals(entry.primaryKey().length(),
                            expectedPkPrefix.length() + UUID.randomUUID().toString().length());
                    assertNotEquals(jsonProcessor.toJson(jsonBody), entry.payload().trim());
                });
    }

    @Test
    public void getOneTest() {

        String randomId = UUID.randomUUID().toString();
        String jsonBody = "{\n" +
                "               \"id\": \"" + randomId + "\", \n" +
                "               \"schemaId\": \"schema0\", \n" +
                "               \"schemaVersion\": 1, \n" +
                "               \"country\": \"US\" \n" +
                "           }";
        String expectedPk = "schema0#" + randomId;
        WriteContext writeContext = WriteContext.builder().build();

        /**
         * Wait until the record is written into DB.
         */
        WriteResult writeResult = singleOpTest(jsonBody, writeContext, WriteResult.class, worldviewDatabase::insertOne);
        writeResult.entries()
                .forEach(entry -> {
                    logger.info("PK: " + entry.primaryKey() + "\n" +
                            "Payload: " + entry.payload());
                    assertEquals(expectedPk, entry.primaryKey());
                    assertEquals(jsonProcessor.toJson(jsonBody), entry.payload().trim());
                });

        /**
         * Get the read result
         */
        ReadContext readContext = ReadContext.builder().build();
        ReadResult readResult = singleOpTest(expectedPk, readContext, ReadResult.class, worldviewDatabase::getOne);

        // TODO Zwang: decide whether we need this
//        readResult
//                .keys()
//                .forEach( key -> {
//                    logger.info("PK: " + key);
//                    assertEquals(key, expectedPk);
//                });

        readResult
                .documents()
                .forEach( document -> {
                    logger.info("Document: " + document);
                    assertEquals(jsonProcessor.toJson(jsonBody), document.payload().get().trim());
                });

        // TODO Zwang: test paging info
//        String expectedPagingInfo = "";
//        assertEquals(readResult.pagingInfo(), expectedPagingInfo);

    }

    @Test
    public void getOneNotExistingRecordTest() {
        String randomId = UUID.randomUUID().toString();
        String jsonBody = "{\n" +
                "               \"id\": \"" + randomId + "\", \n" +
                "               \"schemaId\": \"schema0\", \n" +
                "               \"schemaVersion\": 1, \n" +
                "               \"country\": \"US\" \n" +
                "           }";
        String expectedPk = "schema0#" + randomId;
        WriteContext writeContext = WriteContext.builder().build();

        /**
         * Wait until the record is written into DB.
         */

        WriteResult writeResult = singleOpTest(jsonBody, writeContext, WriteResult.class, worldviewDatabase::insertOne);
        writeResult
                .entries()
                .forEach(entry ->
                {
                    logger.info("PK: " + entry.primaryKey() + "\n" +
                            "Payload: " + entry.payload());
                    assertEquals(expectedPk, entry.primaryKey());
                    assertEquals(jsonProcessor.toJson(jsonBody), entry.payload().trim());
                });

        /**
         * Get one record that does not exist in DB.
         */
        String notExistingId = "schema1#" + randomId;
        ReadContext readContext = ReadContext.builder().build();
        trySingleOpTest(notExistingId, readContext, worldviewDatabase::getOne)
                .onSuccess( success -> {
                    logger.error("A record with not existing primary key is found. Test failed");
                })
                .onFailure( error -> {
                    logger.info("Fail on getOne() with not existing primary key. Test passed");
                    logger.info("Error message: {}", error.getMessage());
                    assertNotNull(error);
                    assertTrue(error instanceof WvReadException);
                    assertEquals(((WvReadException) error).getCode(), VALIDATION_ERROR);
                });

    }

    // TODO: Add unit tests for newly implemented methids.

}
