package com.tracelink.dnp.sdk.database.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxNegativeTestImp;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wv.common.util.Guid;
import io.reactivex.schedulers.Schedulers;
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
import org.powermock.reflect.Whitebox;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.generateRandomDnpUsers;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.randomDnpUser;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

// TODO: add test case for getOneAfterTransaction() after it got implemented
// TODO: add test case for getManyAfterTransaction() after it got implemented
// TODO: add test case for scanAfterTransaction() after it got implemented
// TODO: add test case for queryAfterTransaction() after it got implemented
// TODO: add test case for getByIdAfterTransaction() after it got implemented
/**
 * This class includes all negative unit tests for TLDBClientImpl.java
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class TLDBClientNegativeTest {

    private ContextLogger logger = DnpLoggerFactory.builder().createLogger("TLDBclientImplTest");

    private Vertx vertx = Vertx.vertx();

    private final String APP_NAME = "TLDBclientImplTest";
    private final String DATASPACE = "default";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);
    private final String FAILURE_MESSAGE = "Test failed. Expected to throw a mocked exception.";


    private DbConfig dbConfig;
    private TLDBDelegator delegator;
    private TLDBClient client;
    private TLDatabaseRx internalTLDB = new TLDatabaseRxNegativeTestImp();

    @Before
    public void before() {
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

        client = new TLDBClientImpl(delegator);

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
    public void insertOneNegativeTest() {
        try {
            client.insertOne(randomDnpUser(), mockWriteContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.INSERT_ONE_ERROR_MSG));
        }
    }

    @Test
    public void saveOneNegativeTest() {
        try {
            client.saveOne(randomDnpUser(), mockWriteContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_ONE_ERROR_MSG));
        }
    }

    @Test
    public void deleteOneNegativeTest() {
        try {
            client.deleteOne(randomDnpUser(), mockWriteContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.DELETE_ONE_ERROR_MSG));
        }
    }

    @Test
    public void getOneNegativeTest() {
        try {
            client.getOne(randomDnpUser(), mockReadContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_ONE_ERROR_MSG));
        }
    }

    @Test
    public void getOneLatestNegativeTest() {
        try {
            client.getOne(randomDnpUser(), mockReadContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_ONE_ERROR_MSG));
        }
    }

    @Test
    public void getByIdNegativeTest() {
        try {
            client.getById(randomDnpUser(), Sets.newHashSet(Guid.type1()), mockReadContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_BY_ID_ERROR_MSG));
        }
    }

    @Test
    public void getByIdLatestNegativeTest() {
        try {
            client.getByIdLatest(randomDnpUser(), Sets.newHashSet(Guid.type1()), mockReadContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_BY_ID_ERROR_MSG));
        }
    }

    @Test
    public void insertManyNegativeTest() {
        try {
            client.insertMany(generateRandomDnpUsers(3), mockWriteContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.INSERT_MANY_ERROR_MSG));
        }
    }

    @Test
    public void saveManyNegativeTest() {
        try {
            client.saveMany(generateRandomDnpUsers(3), mockWriteContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_MANY_ERROR_MSG));
        }
    }

    @Test
    public void deleteManyNegativeTest() {
        try {
            client.deleteMany(generateRandomDnpUsers(3), mockWriteContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_MANY_ERROR_MSG));
        }
    }

    @Test
    public void getManyNegativeTest() {
        try {
            client.getMany(generateRandomDnpUsers(3), mockReadContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_MANY_ERROR_MSG));
        }
    }

    @Test
    public void getManyLatestNegativeTest() {
        try {
            client.getManyLatest(generateRandomDnpUsers(3), mockReadContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.GET_MANY_ERROR_MSG));
        }
    }

    @Test
    public void scanNegativeTest() {
        try {
            client.scan("", 0, mockReadContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SCAN_ERROR_MSG));
        }
    }

    @Test
    public void scanLatestNegativeTest() {
        try {
            client.scanLatest("", 0, mockReadContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SCAN_ERROR_MSG));
        }
    }

    @Test
    public void queryNegativeTest() {
        try {
            client.query(Query.builder().build(), mockReadContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.QUERY_ERROR_MSG));
        }
    }

    @Test
    public void queryLatestNegativeTest() {
        try {
            client.queryLatest(Query.builder().build(), mockReadContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.QUERY_ERROR_MSG));
        }
    }

    @Test
    public void batchWriteNegativeTest() {
        try {
            client.batchWrite(client.createWriteBatch(), mockWriteContext()).get();
            fail(FAILURE_MESSAGE);
        } catch (Exception e) {
            assertTrue(e.getMessage().contains(TLDatabaseRxNegativeTestImp.SAVE_MANY_ERROR_MSG));
        }
    }
}
