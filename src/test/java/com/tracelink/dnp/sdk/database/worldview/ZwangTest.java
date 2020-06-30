package com.tracelink.dnp.sdk.database.worldview;

import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.sdk.database.worldview.util.MockingWorldview;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.api.WorldviewClientRx;
import com.tracelink.wv.client.api.WorldviewDatabase;
import com.tracelink.wv.common.schema.SchemaManager;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.powermock.api.mockito.PowerMockito;

import static org.powermock.api.mockito.PowerMockito.spy;

public class ZwangTest {




    /**
     * MockingWorldview is the mocked worldview that can be used when
     * new test cases are created if they need.
     */
    public class MockingWorldview {

        public Vertx vertx;
        public TLDBClientRx clientRx;
        public final String DB_NAME = "testApp-testDataspace-db";
        public com.tracelink.wv.client.internal.WorldviewDatabaseImpl wv;

        private SchemaManager schemaManager;

        public MockingWorldview() throws Exception {
            wv = PowerMockito.mock(com.tracelink.wv.client.internal.WorldviewDatabaseImpl.class);
            schemaManager = new SchemaManager();
            PowerMockito.doReturn(schemaManager).when(wv).getSchemaManager();
            PowerMockito.whenNew(com.tracelink.wv.client.internal.WorldviewDatabaseImpl.class).withAnyArguments().thenReturn(wv);
            vertx = Vertx.vertx();
            var log = Utils.createLogger(vertx, "", "", "", com.tracelink.dnp.sdk.database.worldview.util.MockingWorldview.class, null, null);
            database = spy(new WorldviewDatabaseImpl(vertx)
                    .withContextLogger(log)
                    .withDB(DB_NAME));
        }

        public void mockGetDbInstance() throws Exception {
            Single<Try<WorldviewDatabase>> wvSingleTry = Single.just(Try.ofNullable(wv));
            PowerMockito.doReturn(wvSingleTry).when(clientRx, "getDbInstance");
        }
    }
}
