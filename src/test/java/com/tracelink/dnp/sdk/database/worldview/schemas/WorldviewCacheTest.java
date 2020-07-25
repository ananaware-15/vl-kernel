package com.tracelink.dnp.sdk.database.worldview.schemas;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.database.worldview.WorldviewDatabaseImpl;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.mockWorldviewClientInit;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({WorldviewDatabaseImpl.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class WorldviewCacheTest {

    Vertx vertx = Vertx.vertx();
//    SchemasRepo schemasRepo = SchemasRepo.getInstance();
    WorldviewClientsCache worldviewClientsCache = WorldviewClientsCache.getInstance();
    final String APP_NAME_1 = "LoadSchemasToWorldviewCacheTestApp1";
    final String APP_NAME_2 = "LoadSchemasToWorldviewCacheTestApp2";
    final String DB_NAME_1_A = APP_NAME_1 + "-a-db";
    final String DB_NAME_1_B = APP_NAME_1 + "-b-db";
    final String DB_NAME_2_A = APP_NAME_2 + "-a-db";
	private ContextLogger contextLogger;

    @Before
    public void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("******** Begin Test %s *********", WorldviewCacheTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected ***");
        System.out.println("*************************************************************");

        contextLogger = Utils.createLogger("", "", "", WorldviewCacheTest.class, null, null);
        mockWorldviewClientInit();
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
        DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                .setDbName(DB_NAME_1_A)
                .setAppName(APP_NAME_1)
                .setDataspace("a")
                .build();
        // The cache doesn't have the DB_PAIR client at begining
        assertFalse(worldviewClientsCache.containsWvClient(dbConfig).get());

        // Init a client
        worldviewClientsCache.getWvClient(dbConfig);

        // The cache should have the client
        assertTrue(worldviewClientsCache.containsWvClient(dbConfig).get());

        return;
    }

    @Test
    public void removeSingleWvClientForAppTest() {
        worldviewClientsCache.init(vertx);

        DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                .setDbName(DB_NAME_1_A)
                .setAppName(APP_NAME_1)
                .setDataspace("a")
                .build();
        // The cache doesn't have the DB_PAIR client at begining
        assertFalse(worldviewClientsCache.containsWvClient(dbConfig).get());

        // Init a client
        worldviewClientsCache.getWvClient(dbConfig);

        // The cache should have the client
        assertTrue(worldviewClientsCache.containsWvClient(dbConfig).get());

        // Remove the client. The cache should not have the client anymore.
        worldviewClientsCache.removeWvClientsForApp(APP_NAME_1);
        assertFalse(worldviewClientsCache.containsWvClient(dbConfig).get());
    }

    @Test
    public void removeMultipleWvClientsForAppTest() {
        worldviewClientsCache.init(vertx);

        DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                .setDbName(DB_NAME_1_A)
                .setAppName(APP_NAME_1)
                .setDataspace("a")
                .build();

        // The cache doesn't have the DB_PAIR client at begining
        assertFalse(worldviewClientsCache.containsWvClient(dbConfig).get());

        DbConfig dbConfig1 = DbConfig.DbConfigBuilder.newInstance()
                .setDbName(DB_NAME_1_B)
                .setAppName(APP_NAME_1)
                .setDataspace("a")
                .build();
        DbConfig dbConfig2 = DbConfig.DbConfigBuilder.newInstance()
                .setDbName(DB_NAME_2_A)
                .setAppName(APP_NAME_2)
                .setDataspace("a")
                .build();
        // Init a client
        worldviewClientsCache.getWvClient(dbConfig);
        worldviewClientsCache.getWvClient(dbConfig1);
        worldviewClientsCache.getWvClient(dbConfig2);

        // The cache should have the client
        assertTrue(worldviewClientsCache.containsWvClient(dbConfig).get());
        assertTrue(worldviewClientsCache.containsWvClient(dbConfig1).get());

        // Remove the client. The cache should not have the client anymore.
        worldviewClientsCache.removeWvClientsForApp(APP_NAME_1);
        assertFalse(worldviewClientsCache.containsWvClient(dbConfig).get());
        assertFalse(worldviewClientsCache.containsWvClient(dbConfig1).get());

        // Clients for APP_NAME_2 should not be affected
        assertTrue(worldviewClientsCache.containsWvClient(dbConfig2).get());
    }

    @Test
    public void duplicateKeyTest() {
        worldviewClientsCache.init(vertx);

        DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                .setDbName(DB_NAME_1_A)
                .setAppName(APP_NAME_1)
                .setDataspace("a")
                .build();
        DbConfig dbConfig1 = DbConfig.DbConfigBuilder.newInstance()
                .setDbName(DB_NAME_1_A)
                .setAppName(APP_NAME_1)
                .setDataspace("a")
                .build();

        // The cache doesn't have the DB_PAIR client at begining
        assertFalse(worldviewClientsCache.containsWvClient(dbConfig).get());
        assertFalse(worldviewClientsCache.containsWvClient(dbConfig1).get());


        // Init a client for DB_PAIR_1_A
        worldviewClientsCache.getWvClient(dbConfig);

        // The cache should have the client
        assertTrue(worldviewClientsCache.containsWvClient(dbConfig).get());

        // Init a client for DB_PAIR_1_A_DUP
        worldviewClientsCache.getWvClient(dbConfig1);

        // The client for DB_PAIR_1_A_DUP should be in the cache
        assertTrue(worldviewClientsCache.containsWvClient(dbConfig1).get());

        // The hashCode for these two are same
        assertEquals(dbConfig.hashCode(), dbConfig1.hashCode());

        // The client for DB_PAIR_1_A should be found
        assertTrue(worldviewClientsCache.containsWvClient(dbConfig).get());

        // Remove the client. The cache should not have the client anymore.
        worldviewClientsCache.removeWvClientsForApp(APP_NAME_1);
        assertFalse(worldviewClientsCache.containsWvClient(dbConfig).get());
        assertFalse(worldviewClientsCache.containsWvClient(dbConfig1).get());
    }
}
