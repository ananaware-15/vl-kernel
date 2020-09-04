package com.tracelink.dnp.sdk.database.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.database.worldview.util.MockingWorldview;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.database.TLDatabaseImpl;
import com.tracelink.wv.client.result.ReadResult;
import com.tracelink.wv.client.result.WriteResult;
import com.tracelink.wv.client.result.WriteResultEntry;
import com.tracelink.wv.common.internal.communication.DataWrapper;
import com.tracelink.wv.common.model.context.ReadContext;
import com.tracelink.wv.common.model.context.WriteContext;
import com.tracelink.wv.common.schema.SchemaManager;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.ArrayList;
import java.util.List;

import static com.tracelink.dnp.sdk.database.worldview.util.WorldviewDatabaseImpUtils.generateOneRandomDogIdPair;
import static com.tracelink.dnp.sdk.database.worldview.util.WorldviewDatabaseImpUtils.generateOneRandomDogPair;
import static com.tracelink.dnp.sdk.database.worldview.util.WorldviewDatabaseImpUtils.generateTwoRandomDogIdPairs;
import static com.tracelink.dnp.sdk.database.worldview.util.WorldviewDatabaseImpUtils.generateTwoRandomDogsPair;
import static com.tracelink.dnp.sdk.database.worldview.util.WorldviewDatabaseImpUtils.loadDogSchemas;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * This is the class to run test cases for worldview implemented by logicalDb.
 * Typically when you would like to create a test case, follow these steps:
 *  1.Create a test case that calls the chainAsync
 *      with a method you created which will call corresponding worldview api (e.g. insertOneSuccessTest())
 *  2.Create the method that calls worldview api (e.g. this.insertOne())
 *  3.Create the method to mock result (e.g. mockInsertOneWriteResult)
 *  4.Create the method to validate the result if needed (e.g. validateSuccessWriteResult)
 *
 * Notes: When testcase fails with the dataWrapper has lots of null fields,
 *        check if you call DataWrapper.init() when create dataWrapper.
 */

// TODO Ignoring this test since the wv.getSchemaManager() needs the json-java-tools schema Validator and we have
//  added that to the exclusions, since it's causing runtime class not not found exception for JsonPatch
// Ticket -> https://tracelink.jira.com/browse/TLNK-19950
@Ignore
@RunWith(PowerMockRunner.class)
@PrepareForTest({TLDatabaseImpl.class, WorldviewDatabaseImpl.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class WorldviewDatabaseLogicalDbTest {

    private MockingWorldview mockingWorldview;
    private SchemaManager schemaManager;
    private ContextLogger contextLogger;

    @Before
    public void setup() throws Exception {
        mockingWorldview = new MockingWorldview();
        schemaManager = mockingWorldview.wv.getSchemaManager();
        contextLogger = Utils
                .createLogger("", "", "", WorldviewDatabaseLogicalDbTest.class, null, null);
        /**
         * Load the schemas that will be used in these test cases.
         * Customize more load schemas functions for other tests.
         */
        loadDogSchemas(schemaManager);
        contextLogger.info("************************ TEST STARTS ************************");
    }

    @After
    public void tearDown() {
        mockingWorldview.vertx.close();
        contextLogger.info("************************ TEST ENDS ************************");
    }

    /**
     * Test WorldviewDatabaseImpl.insertOne() with positive test case.
     * @throws Exception
     */
    @Test
    public void insertOneSuccessTest() throws Exception {
        Pair<String, DataWrapper> pair = generateOneRandomDogPair(schemaManager);
        com.tracelink.dnp.api.database.context.WriteContext apiContext =
                com.tracelink.dnp.api.database.context.WriteContext.builder().build();
        chainAsync(pair, apiContext, this::insertOne);
    }

    private void insertOne(Pair<String, DataWrapper> pair,
                           com.tracelink.dnp.api.database.context.WriteContext apiContext) throws Exception {
        contextLogger.info("**************** Testing insertOne ...... ****************");
        Single<Try<WriteResult>> result = mockInsertOneWriteResult(pair.getRight());
        when(mockingWorldview.wv.insertOne(eq(pair.getLeft()), any(WriteContext.class))).thenReturn(result);
        mockingWorldview.mockGetDbInstance();
        Single<Try<com.tracelink.dnp.api.database.result.WriteResult>> writeResultTrySingle = mockingWorldview.database
                .insertOne(pair.getLeft(), apiContext);
        validateSuccessWriteResult(pair, writeResultTrySingle);
    }

    private Single<Try<WriteResult>> mockInsertOneWriteResult(DataWrapper dataWrapper) {
        return Single.just(
                Try.ofNullable(
                        WriteResult.builder()
                                .withEntry(
                                        WriteResultEntry
                                                .builder()
                                                .withPrimaryKey(dataWrapper.getKey())
                                                .withMetadata(dataWrapper.getMetadata())
                                                .withPayload(dataWrapper.getData())
                                                .build()
                                        ).build()));
    }

    /**
     * Test worldviewDatabaseImp.insertMany() with positive test case
     * @throws Exception
     */
    @Test
    public void insertManySucessTest() throws Exception {
        Pair<List<String>, List<DataWrapper>> pair = generateTwoRandomDogsPair(schemaManager);
        com.tracelink.dnp.api.database.context.WriteContext apiContext =
                com.tracelink.dnp.api.database.context.WriteContext.builder().build();
        chainAsync(pair, apiContext, this::insertMany);
    }

    private void insertMany(Pair<List<String>, List<DataWrapper>> pair,
                            com.tracelink.dnp.api.database.context.WriteContext apiContext) throws Exception {
        contextLogger.info("**************** Testing insertMany ...... ****************");
        Single<Try<WriteResult>> result = mockInsertManyWriteResult(pair.getRight());
        when(mockingWorldview.wv.insertMany(eq(pair.getLeft()), any(WriteContext.class))).thenReturn(result);
        mockingWorldview.mockGetDbInstance();
        Single<Try<com.tracelink.dnp.api.database.result.WriteResult>> writeResultTrySingle = mockingWorldview.database
                .insertMany(pair.getLeft(), apiContext);
        validateSuccessWriteResult(pair, writeResultTrySingle);
    }

    private Single<Try<WriteResult>> mockInsertManyWriteResult(List<DataWrapper> wrappers) {
        WriteResult.WriteResultBuilder writeResultBuilder = WriteResult.builder();
        wrappers.forEach((dataWrapper) -> {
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

    /**
     * Test worldviewDatabaseImp.getOne() with positive test case
     * @throws Exception
     */
    @Test
    public void getOneSuccessTest() throws Exception {
        Pair<String, String> pair = generateOneRandomDogIdPair(schemaManager);
        com.tracelink.dnp.api.database.context.ReadContext apiContext =
                com.tracelink.dnp.api.database.context.ReadContext.builder().build();
        chainAsync(pair, apiContext, this::getOne);
    }

    private void getOne(Pair<String, String> pair,
                        com.tracelink.dnp.api.database.context.ReadContext apiContext) throws Exception {
        contextLogger.info("**************** Testing getOne ...... ****************");
        Single<Try<ReadResult>> result = mockGetOneReadResult(pair.getRight());
        when(mockingWorldview.wv.getOne(eq(pair.getLeft()), any(ReadContext.class))).thenReturn(result);
        mockingWorldview.mockGetDbInstance();
        Single<Try<com.tracelink.dnp.api.database.result.ReadResult>> readResultTrySingle = mockingWorldview.database
                .getOne(pair.getLeft(), apiContext);
        validateSuccessReadResult(pair, readResultTrySingle);
    }

    private Single<Try<ReadResult>> mockGetOneReadResult(String key) {
        return Single.just(
                Try.ofNullable(
                        ReadResult.builder()
                        .addPrimaryKey(key)
                        .build()
                ));
    }

    /**
     * Test worldviewDatabaseImp.getMany() with positive test case
     * @throws Exception
     */
    @Test
    public void getManySuccessTest() throws Exception {
        Pair<List<String>, List<String>> pair = generateTwoRandomDogIdPairs(schemaManager);
        com.tracelink.dnp.api.database.context.ReadContext apiContext =
                com.tracelink.dnp.api.database.context.ReadContext.builder().build();
        chainAsync(pair, apiContext, this::getMany);
    }

    private void getMany(Pair<List<String>, List<String>> pair,
            com.tracelink.dnp.api.database.context.ReadContext apiContext) throws Exception {
        contextLogger.info("**************** Testing getMany ...... ****************");
        Single<Try<ReadResult>> result = mockGetManyWriteResult(pair.getRight());
        when(mockingWorldview.wv.getMany(eq(pair.getLeft()), any(ReadContext.class))).thenReturn(result);
        mockingWorldview.mockGetDbInstance();
        Single<Try<com.tracelink.dnp.api.database.result.ReadResult>> readResultTrySingle = mockingWorldview.database
                .getMany(pair.getLeft(), apiContext);
        validateSuccessReadResult(pair, readResultTrySingle);
    }

    private Single<Try<ReadResult>> mockGetManyWriteResult(List<String> keys) {
        ReadResult.Builder builder = ReadResult.builder();
        keys.forEach(key -> builder.addPrimaryKey(key));
        return Single.just(
                Try.ofNullable(
                        builder.build()
                ));
    }

    /**
     * Helper interface
     * @param <T>
     * @param <U>
     */
    @FunctionalInterface
    public interface CheckedAsyncFunction<T, U> {
        void accept(T subject, U params) throws Exception;
    }

    private <T, U> void chainAsync(T pair, U context, CheckedAsyncFunction<T, U> fx) throws Exception {
        fx.accept(pair, context);
    }

    /**
     * Methods to validate write or read results.
     * @param pair
     * @param writeResultTrySingle
     */
    private void validateSuccessWriteResult(
            Pair pair, Single<Try<com.tracelink.dnp.api.database.result.WriteResult>> writeResultTrySingle) {
        if ((pair.getLeft()).equals(pair.getLeft().toString())) {
            writeResultTrySingle
                    .test()
                    .assertValue(
                            writeResultTry ->
                                (((DataWrapper) pair.getRight()).getKey())
                                        .equals(writeResultTry.get().entries().get(0).primaryKey())
                    );
        } else {
            List<String> jsons = (ArrayList) pair.getLeft();
            List<DataWrapper> dogWrappers = (ArrayList) pair.getRight();
            writeResultTrySingle
                    .test()
                    .assertValue(writeResultTry -> writeResultTry.get().entries().size() == jsons.size())
                    .assertValue(
                            writeResultTry -> {
                                boolean valid = true;
                                for (int i = 0; i < jsons.size(); i++) {
                                    valid = valid
                                            && dogWrappers.get(i).getKey()
                                            .equals(writeResultTry.get().entries().get(i).metadata().getPrimaryKey());
                                }
                                return valid;
                            }
                    );
        }
    }

    private void validateSuccessReadResult(
            Pair pair, Single<Try<com.tracelink.dnp.api.database.result.ReadResult>> readResultTrySingle) {
        if ((pair.getLeft()).equals(pair.getLeft().toString())) {
            readResultTrySingle
                    .test()
                    .assertValue(
                            readResultTry -> pair.getRight().equals(readResultTry.get().documents().get(0).primaryKey().get())
                    );
        } else {
            List<String> keys = (ArrayList) pair.getLeft();
            readResultTrySingle
                    .test()
                    .assertValue(readResultTry -> keys.size() == readResultTry.get().documents().size())
                    .assertValue(
                            readResultTry -> {
                                boolean valid = true;
                                for (int i = 0; i < keys.size(); i++) {
                                    valid = valid
                                            && keys.get(i)
                                            .equals(readResultTry.get().documents().get(i).primaryKey().get());
                                }
                                return valid;
                            }
                    );
        }
    }

}
