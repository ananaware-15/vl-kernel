//package com.tracelink.tde.sdk.database.worldview;
//
//import com.tracelink.dnp.utils.functional.Try;
//import com.tracelink.tde.sdk.database.worldview.model.Dog;
//import com.tracelink.wv.client.api.WorldviewDatabase;
//import com.tracelink.wv.client.result.WriteResult;
//import com.tracelink.wv.client.result.WriteResultEntry;
//import com.tracelink.wv.client.utils.DataWrapper;
//import com.tracelink.wv.common.model.context.WriteContext;
//import io.reactivex.Single;
//import io.vertx.core.logging.Logger;
//import io.vertx.core.logging.LoggerFactory;
//import io.vertx.reactivex.core.Vertx;
//import org.apache.commons.lang3.tuple.Pair;
//import org.junit.After;
//import org.junit.Before;
//import org.junit.Test;
//import org.junit.runner.RunWith;
//import org.mockito.Mockito;
//import org.powermock.api.mockito.PowerMockito;
//import org.powermock.core.classloader.annotations.PrepareForTest;
//import org.powermock.modules.junit4.PowerMockRunner;
//
//import javax.xml.crypto.Data;
//import java.lang.reflect.Array;
//import java.util.ArrayList;
//import java.util.List;
//
//import static org.junit.Assert.assertEquals;
//import static org.mockito.ArgumentMatchers.any;
//import static org.mockito.ArgumentMatchers.eq;
//import static org.powermock.api.mockito.PowerMockito.doReturn;
//import static org.powermock.api.mockito.PowerMockito.spy;
//import static org.powermock.api.mockito.PowerMockito.when;
//
///**
// * This is the class to run test cases for worldview implemented by logicalDb.
// * Typically when you would like to create a test case, follow these steps:
// *  1.Create a test case that calls the chainAsync
// *      with a method you created which will call corresponding worldview api (e.g. insertOneSuccessTest())
// *  2.Create the method that calls worldview api (e.g. this.insertOne())
// *  3.Create the method to mock result (e.g. mockInsertOneWriteResult)
// *  4.Create the method to validate the result if needed (e.g. validateSuccessWriteResult)
// *
// * Notes: When testcase fails with the dataWrapper has lots of null fields,
// *        check if you call DataWrapper.init() when create dataWrapper.
// */
//@RunWith(PowerMockRunner.class)
//@PrepareForTest({com.tracelink.wv.client.internal.WorldviewDatabaseImpl.class, com.tracelink.tde.sdk.database.worldview.WorldviewDatabaseImpl.class})
//public class WorldviewDatabaseLogicalDbTest {
//
//    private static final Logger logger = LoggerFactory.getLogger(WorldviewDatabaseHazelcastTest.class);
//    private Vertx vertx;
//    private WorldviewDatabaseImpl database;
//    private final String DB_NAME = "testApp-testDataspace-db";
//    private com.tracelink.wv.client.internal.WorldviewDatabaseImpl wv;
//
//    @Before
//    public void setup() throws Exception {
//        wv = PowerMockito.mock(com.tracelink.wv.client.internal.WorldviewDatabaseImpl.class);
//        PowerMockito.whenNew(com.tracelink.wv.client.internal.WorldviewDatabaseImpl.class).withAnyArguments().thenReturn(wv);
//        vertx = Vertx.vertx();
//        database = spy(new WorldviewDatabaseImpl(vertx).withDB(DB_NAME));
//        logger.info("************************ TEST STARTS ************************");
//    }
//
//    @After
//    public void tearDown() {
//        vertx.close();
//        logger.info("************************ TEST ENDS ************************");
//    }
//
//    @Test
//    public void insertOneSuccessTest() throws Exception {
//        Pair<String, DataWrapper> pair = generateRandomOneParam();
//        com.tracelink.tde.api.database.context.WriteContext apiContext =
//                com.tracelink.tde.api.database.context.WriteContext.builder().build();
//        chainAsync(pair, apiContext, this::insertOne);
//    }
//
//    private void insertOne(
//            Pair<String, DataWrapper> pair, com.tracelink.tde.api.database.context.WriteContext apiContext) throws Exception {
//        logger.info("**************** Testing insertOne ...... ****************");
//        Single<Try<WriteResult>> result = mockInsertOneWriteResult(pair.getRight());
//        when(wv.insertOne(eq(pair.getLeft()), any(WriteContext.class))).thenReturn(result);
//        mockGetDbInstance();
//        Single<Try<com.tracelink.tde.api.database.result.WriteResult>> writeResultTrySingle = database.insertOne(pair.getLeft(), apiContext);
//        validateSuccessWriteResult(pair, writeResultTrySingle);
//    }
//
//    private Single<Try<WriteResult>> mockInsertOneWriteResult(DataWrapper dataWrapper) {
//        return Single.just(
//                Try.ofNullable(
//                        WriteResult.builder()
//                                .withEntry(
//                                        WriteResultEntry
//                                                .builder()
//                                                .withPrimaryKey(dataWrapper.getKey())
//                                                .withMetadata(dataWrapper.getMetadata())
//                                                .withPayload(dataWrapper.getData())
//                                                .build()
//                                        ).build()));
//    }
//
//    @Test
//    public void insertManySucessTest() throws Exception {
//        Pair<List<String>, List<DataWrapper>> pair = generateRandomListParamSizeTwo();
//        com.tracelink.tde.api.database.context.WriteContext apiContext =
//                com.tracelink.tde.api.database.context.WriteContext.builder().build();
//        chainAsync(pair, apiContext, this::insertMany);
//    }
//
//    private void insertMany(
//            Pair<List<String>, List<DataWrapper>> pair, com.tracelink.tde.api.database.context.WriteContext apiContext) throws Exception {
//        logger.info("**************** Testing insertMany ...... ****************");
//        Single<Try<WriteResult>> result = mockInsertManyWriteResult(pair.getRight());
//        when(wv.insertMany(eq(pair.getLeft()), any(WriteContext.class))).thenReturn(result);
//        mockGetDbInstance();
//        Single<Try<com.tracelink.tde.api.database.result.WriteResult>> writeResultTrySingle = database.insertMany(pair.getLeft(), apiContext);
//        validateSuccessWriteResult(pair, writeResultTrySingle);
//    }
//
//    private Single<Try<WriteResult>> mockInsertManyWriteResult(List<DataWrapper> wrappers) {
//        WriteResult.WriteResultBuilder writeResultBuilder = WriteResult.builder();
//        wrappers.forEach((dataWrapper) -> {
//            writeResultBuilder.withEntry(
//                    WriteResultEntry
//                            .builder()
//                            .withPrimaryKey(dataWrapper.getKey())
//                            .withMetadata(dataWrapper.getMetadata())
//                            .withPayload(dataWrapper.getData())
//                            .build());
//        });
//        WriteResult writeResult = writeResultBuilder.build();
//        return Single.just(Try.ofNullable(writeResult));
//    }
//
//    @Test
//    public void getOneSuccessTest() {
//
//    }
//
//
//    private Pair<String, DataWrapper> generateRandomOneParam() {
//        String json = Dog.randomDog().toJson();
//        DataWrapper dogWrapper = new DataWrapper(json, Dog.getNonCompoundSchema());
//        dogWrapper.init();
//        return Pair.of(json, dogWrapper);
//    }
//
//    private Pair<List<String>, List<DataWrapper>> generateRandomListParamSizeTwo() {
//        List<Dog> dogs = new ArrayList<>();
//        Dog dog1 = Dog.randomDog();
//        Dog dog2 = Dog.randomDifferentIdDog(dog1);
//        dogs.add(dog1);
//        dogs.add(dog2);
//
//        List<String> jsons = new ArrayList<>();
//        jsons.add(dog1.toJson());
//        jsons.add(dog2.toJson());
//
//        List<DataWrapper> dogWrappers = createDataWrapperList(jsons);
//        return Pair.of(jsons, dogWrappers);
//    }
//
//    private List<DataWrapper> createDataWrapperList(List<String> jsons) {
//        List<DataWrapper> dataWrapperList = new ArrayList<>();
//        for (String json : jsons) {
//            DataWrapper dataWrapper = new DataWrapper(json, Dog.getNonCompoundSchema());
//            dataWrapper.init();
//            dataWrapperList.add(dataWrapper);
//        }
//        return dataWrapperList;
//    }
//
//    @FunctionalInterface
//    public interface CheckedAsyncFunction<T, U> {
//        void accept(T subject, U params) throws Exception;
//    }
//
//    private <T, U> void chainAsync(T pair, U context, CheckedAsyncFunction<T, U> fx) throws Exception {
//        fx.accept(pair, context);
//    }
//
//    private void mockGetDbInstance() throws Exception {
//        Single<Try<WorldviewDatabase>> wvSingleTry = Single.just(Try.ofNullable(wv));
//        PowerMockito.doReturn(wvSingleTry).when(database, "getDbInstance");
//    }
//
//    private void validateSuccessWriteResult(
//            Pair pair, Single<Try<com.tracelink.tde.api.database.result.WriteResult>> writeResultTrySingle) {
//        if ((pair.getLeft()).equals(pair.getLeft().toString())) {
//            writeResultTrySingle.subscribe(
//                    writeResultTry -> {
//                        assertEquals(((DataWrapper) pair.getRight()).getKey(), writeResultTry.get().entries().get(0).primaryKey());
//                    }
//            );
//            return;
//        }
//        List<String> jsons = (ArrayList) pair.getLeft();
//        List<DataWrapper> dogWrappers = (ArrayList) pair.getRight();
//        writeResultTrySingle.subscribe(
//                writeResultTry -> {
//                    int size = writeResultTry.get().entries().size();
//                    assertEquals(size, jsons.size());
//                    for (int i = 0; i < size; i++) {
//                        assertEquals(dogWrappers.get(i).getKey(), writeResultTry.get().entries().get(i).metadata().getPrimaryKey());
//                    }
//                });
//    }
//
//}