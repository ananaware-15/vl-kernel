package com.tracelink.tde.sdk.database.worldview;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.sdk.database.worldview.model.Dog;
import com.tracelink.wv.client.result.WriteResult;
import com.tracelink.wv.client.result.WriteResultEntry;
import com.tracelink.wv.client.utils.DataWrapper;
import com.tracelink.wv.common.model.context.WriteContext;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.ArrayList;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.anyObject;
import static org.powermock.api.mockito.PowerMockito.doReturn;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PrepareForTest({com.tracelink.wv.client.internal.WorldviewDatabaseImpl.class})
public class WorldviewDatabaseLogicalDbTest {

    private Vertx vertx;
    private WorldviewDatabaseImpl database;
    private final String DB_NAME = "testApp-testDataspace-db";
    private com.tracelink.wv.client.internal.WorldviewDatabaseImpl wv;

    @Before
    public void setup() throws Exception {
//        wv = PowerMockito.spy(new com.tracelink.wv.client.internal.WorldviewDatabaseImpl());
        wv = PowerMockito.mock(com.tracelink.wv.client.internal.WorldviewDatabaseImpl.class);
        PowerMockito.whenNew(com.tracelink.wv.client.internal.WorldviewDatabaseImpl.class).withAnyArguments().thenReturn(wv);
        vertx = Vertx.vertx();
        database = spy(new WorldviewDatabaseImpl(vertx).withDB(DB_NAME));
        Single<Try<com.tracelink.wv.client.internal.WorldviewDatabaseImpl>> wvSingleTry = Single.just(Try.ofNullable(wv));
        doReturn(wvSingleTry).when(database, "getDbInstance");

//        database.withDB(DB_NAME);
    }

    @After
    public void tearDown() {
        /**
         * TODO : make sure it is correct
         */
        vertx.close();
    }

    @Test
    public void insertManySucessTest() throws Exception {
        List<String> jsons = new ArrayList<>();
        Dog dog1 = Dog.randomDog();
        Dog dog2 = Dog.randomDifferentIdDog(dog1);
        jsons.add(dog1.toJson());
        jsons.add(dog2.toJson());

        WriteContext writeContext = new WriteContext();

//        PowerMockito.when(wv, "insertMany", eq(jsons), anyObject()).thenReturn(mockInsertManyWriteResult(jsons));
        Single<Try<WriteResult>> result = mockInsertManyWriteResult(jsons);
//        when(wv.insertMany(any(ArrayList.class), any(WriteContext.class))).thenReturn(result);
//        when(wv, "insertMany", jsons, writeContext).thenReturn(result);
        Mockito.when(wv.insertMany(jsons, writeContext)).thenReturn(result);

        com.tracelink.tde.api.database.context.WriteContext apiContext =
                com.tracelink.tde.api.database.context.WriteContext.builder().build();
        Single<Try<com.tracelink.tde.api.database.result.WriteResult>> writeResultTrySingle = database.insertMany(jsons, apiContext);
        writeResultTrySingle.subscribe(
                writeResultTry -> {
                    System.out.println("sdsdsdsds");
                    int size = writeResultTry.get().entries().size();
                    System.out.println(size);
                });
    }

    private Single<Try<WriteResult>> mockInsertManyWriteResult(List<String> jsons) {
        WriteResult.WriteResultBuilder writeResultBuilder = WriteResult.builder();
        List<DataWrapper> dataWrapperList = new ArrayList<>();
        for (String json : jsons) {
            DataWrapper dataWrapper = new DataWrapper(json, Dog.getNonCompoundSchema());
            dataWrapper.init();
            dataWrapperList.add(dataWrapper);
        }
        dataWrapperList.forEach((dataWrapper) -> {
            writeResultBuilder.withEntry(
                    WriteResultEntry
                            .builder()
                            .withPrimaryKey(dataWrapper.getKey())
                            .withMetadata(dataWrapper.getMetadata())
                            .withPayload(dataWrapper.getData())
                            .build());
        });
        WriteResult writeResult = writeResultBuilder.build();
        return Single.just(Try.ofNullable(writeResult));
    }
}