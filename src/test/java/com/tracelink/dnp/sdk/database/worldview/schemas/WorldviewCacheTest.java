package com.tracelink.dnp.sdk.database.worldview.schemas;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.utils.Utils;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class WorldviewCacheTest {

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
    final Pair<String, String> DB_PAIR_1_A_DUP = Pair.of(DB_NAME_1_A, APP_NAME_1);
    private ContextLogger contextLogger;

    @Before
    public void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("******** Begin Test %s *********", WorldviewCacheTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected ***");
        System.out.println("*************************************************************");

        contextLogger = Utils.createLogger(vertx, "", "", "", WorldviewCacheTest.class);
    }

    @After
    public void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("********* End Test %s **********", WorldviewCacheTest.class.getSimpleName()));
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

    @Test
    public void duplicateKeyTest() {
        worldviewClientsCache.init(vertx);

        // The cache doesn't have the DB_PAIR client at begining
        assertFalse(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());
        assertFalse(worldviewClientsCache.containsWvClient(DB_PAIR_1_A_DUP).get());

        // Init a client for DB_PAIR_1_A
        worldviewClientsCache.getWvClient(DB_PAIR_1_A);

        // The cache should have the client
        assertTrue(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());

        // Init a client for DB_PAIR_1_A_DUP
        worldviewClientsCache.getWvClient(DB_PAIR_1_A_DUP);

        // The client for DB_PAIR_1_A_DUP should be in the cache
        assertTrue(worldviewClientsCache.containsWvClient(DB_PAIR_1_A_DUP).get());

        // The hashCode for these two are same
        assertEquals(DB_PAIR_1_A.hashCode(), DB_PAIR_1_A_DUP.hashCode());

        // The client for DB_PAIR_1_A should be found
        assertTrue(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());

        // Remove the client. The cache should not have the client anymore.
        worldviewClientsCache.removeWvClientsForApp(APP_NAME_1);
        assertFalse(worldviewClientsCache.containsWvClient(DB_PAIR_1_A).get());
        assertFalse(worldviewClientsCache.containsWvClient(DB_PAIR_1_A_DUP).get());
    }
}
