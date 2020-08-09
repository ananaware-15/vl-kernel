package com.tracelink.dnp.sdk.database.worldview.util;

import com.tracelink.dnp.sdk.database.worldview.WorldviewDatabaseImpl;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.api.TLDatabase;
import com.tracelink.wv.client.database.TLDatabaseImpl;
import com.tracelink.wv.common.schema.SchemaManager;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.powermock.api.mockito.PowerMockito;

import static org.powermock.api.mockito.PowerMockito.spy;


/**
 * MockingWorldview is the mocked worldview that can be used when
 * new test cases are created if they need.
 */
public class MockingWorldview {

    public Vertx vertx;
    public WorldviewDatabaseImpl database;
    public final String DB_NAME = "testApp-testDataspace-db";
    public TLDatabaseImpl wv;

    private SchemaManager schemaManager;

    public MockingWorldview() throws Exception {
        wv = PowerMockito.mock(TLDatabaseImpl.class);
        schemaManager = new SchemaManager();
        PowerMockito.doReturn(schemaManager).when(wv).getSchemaManager();
        PowerMockito.whenNew(TLDatabaseImpl.class).withAnyArguments().thenReturn(wv);
        vertx = Vertx.vertx();
        var log = Utils.createLogger("", "", "", MockingWorldview.class, null, null);
        database = spy(WorldviewDatabaseImpl.builder()
                .withVertx(vertx)
                .withLogger(log)
                .withDbName(DB_NAME)
                .build());
    }

    public void mockGetDbInstance() throws Exception {
        Single<Try<TLDatabase>> wvSingleTry = Single.just(Try.ofNullable(wv));
        PowerMockito.doReturn(wvSingleTry).when(database, "getDbInstance");
    }
}
