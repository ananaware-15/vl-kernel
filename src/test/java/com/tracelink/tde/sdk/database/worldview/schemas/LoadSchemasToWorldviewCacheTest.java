package com.tracelink.tde.sdk.database.worldview.schemas;

import com.tracelink.tde.sdk.database.worldview.WorldviewClientsCache;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class LoadSchemasToWorldviewCacheTest {

    Vertx vertx = Vertx.vertx();
//    SchemasRepo schemasRepo = SchemasRepo.getInstance();
    WorldviewClientsCache worldviewClientsCache = WorldviewClientsCache.getInstance();
    final String APP_NAME_1 = "LoadSchemasToWorldviewCacheTestApp1";
    final String APP_NAME_2 = "LoadSchemasToWorldviewCacheTestApp2";
    final String DB_NAME_1_A = APP_NAME_1 + "-a-db";
    final String DB_NAME_1_B = APP_NAME_1 + "-b-db";
    final String DB_NAME_2_A = APP_NAME_2 + "-a-db";
    final Pair<String, String> DB_PAIR_1_A = Pair.of(DB_NAME_1_A, APP_NAME_1);
    final Pair<String, String> DB_PAIR_1_B = Pair.of(DB_NAME_1_B, APP_NAME_1);
    final Pair<String, String> DB_PAIR_2_A = Pair.of(DB_NAME_2_A, APP_NAME_2);

    @Before
    public void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("******** Begin Test %s *********", LoadSchemasToWorldviewCacheTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected ***");
        System.out.println("*************************************************************");
    }

    @After
    public void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("********* End Test %s **********", LoadSchemasToWorldviewCacheTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Test
    public void getWvClientTest() {
        worldviewClientsCache.init(vertx);

        // The cache doesn't have the DB_PAIR client at begining
        assertFalse(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());

        // Init a client
        worldviewClientsCache.getWvClient(DB_PAIR_1_A);

        // The cache should have the client
        assertTrue(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());

        return;
    }

    @Test
    public void removeSingleWvClientForAppTest() {
        worldviewClientsCache.init(vertx);

        // The cache doesn't have the DB_PAIR client at begining
        assertFalse(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());

        // Init a client
        worldviewClientsCache.getWvClient(DB_PAIR_1_A);

        // The cache should have the client
        assertTrue(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());

        // Remove the client. The cache should not have the client anymore.
        worldviewClientsCache.removeWvClientsForApp(APP_NAME_1);
        assertFalse(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());
    }

    @Test
    public void removeMultipleWvClientsForAppTest() {
        worldviewClientsCache.init(vertx);

        // The cache doesn't have the DB_PAIR client at begining
        assertFalse(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());

        // Init a client
        worldviewClientsCache.getWvClient(DB_PAIR_1_A);
        worldviewClientsCache.getWvClient(DB_PAIR_1_B);
        worldviewClientsCache.getWvClient(DB_PAIR_2_A);


        // The cache should have the client
        assertTrue(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());
        assertTrue(worldviewClientsCache.containsWvClient(DB_PAIR_1_B).get());

        // Remove the client. The cache should not have the client anymore.
        worldviewClientsCache.removeWvClientsForApp(APP_NAME_1);
        assertFalse(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());
        assertFalse(worldviewClientsCache.containsWvClient(DB_PAIR_1_B).get());

        // Clients for APP_NAME_2 should not be affected
        assertTrue(worldviewClientsCache.containsWvClient(DB_PAIR_2_A).get());
    }
}
