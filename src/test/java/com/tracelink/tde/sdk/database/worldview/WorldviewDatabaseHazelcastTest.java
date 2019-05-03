package com.tracelink.tde.sdk.database.worldview;

import com.tracelink.tde.api.database.result.WriteResult;
import com.tracelink.tde.sdk.database.worldview.util.JsonProcessor;
import com.tracelink.tde.sdk.database.worldview.util.SingleResult;
import com.tracelink.tde.sdk.database.worldview.util.SyncHelper;
import io.reactivex.Single;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.UUID;

import static org.junit.Assert.assertEquals;
public class WorldviewDatabaseHazelcastTest {

    private static final Logger logger = LoggerFactory.getLogger(WorldviewDatabaseHazelcastTest.class);
    private static final JsonProcessor jsonProcessor = new JsonProcessor();

    private Vertx vertx;
//    private W
    WorldviewContextDatabase worldviewContextDatabase;
    WorldviewDatabase worldviewDatabase;
    final String DB_NAME = "testDB";

    @Before
    public void setup() {
        vertx = Vertx.vertx();
        worldviewContextDatabase = new WorldviewContextDatabase(vertx);
        worldviewDatabase = worldviewContextDatabase.withDB(DB_NAME).wv();
        System.out.println("=======zwang: " + worldviewDatabase.worldviewDatabase == null);
    }

    @After
    public void finish() {
        // TODO: shutdown database
//        worldviewDatabase.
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

        Single<WriteResult> writeResultSingle = worldviewDatabase
                .insertOne(jsonBody)
                .get();

        SingleResult singleResult = SyncHelper
                .getSynHelperInstance()
                .blockForResult(writeResultSingle, 30 * 1000);

        WriteResult writeResult = (WriteResult) singleResult.getWorldviewResult();

        writeResult.entries().forEach(entry ->
            {
                logger.info("PK: " + entry.primaryKey() + "\n" +
                            "Payload: " + entry.payload());
                assertEquals(expectedPk, entry.primaryKey());
                assertEquals(jsonProcessor.toJson(jsonBody), entry.payload().trim());
            });
    }
}
