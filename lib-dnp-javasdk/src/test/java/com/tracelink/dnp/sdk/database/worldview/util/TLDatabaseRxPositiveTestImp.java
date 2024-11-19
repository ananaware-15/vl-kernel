package com.tracelink.dnp.sdk.database.worldview.util;

import com.arangodb.velocypack.VPackSlice;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.result.DeleteResult;
import com.tracelink.wv.client.result.ReadResult;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import com.tracelink.wv.client.result.WriteResult;
import com.tracelink.wv.client.result.WriteResultEntry;
import com.tracelink.wv.client.utils.MetricUtil;
import com.tracelink.wv.utils.common.model.context.ReadContext;
import com.tracelink.wv.utils.common.model.context.WriteContext;
import com.tracelink.wv.utils.common.model.misc.Metadata;
import com.tracelink.wv.utils.common.model.query.Query;
import com.tracelink.wv.utils.common.schema.IndexDef;
import com.tracelink.wv.utils.common.schema.ServerSchemaManager;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import com.tracelink.wv.utils.common.util.VPackUtils;
import io.reactivex.Single;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;

/**
 * A test class for positive TLDB client unit tests.
 * It is only used for POSITIVE TESTS.
 * This class implements TLDatabaseRx, and will return given created objects.
 */
public class TLDatabaseRxPositiveTestImp implements TLDatabaseRx {

    public static WriteResult MOCKING_WRITE_RESULT;
    public static ReadResult MOCKING_READ_RESULT;
    public static DeleteResult MOCKING_DELETE_RESULT;
    public static WriteResult MOCKING_MULTIPLE_WRITE_RESULT;
    public static ReadResult MOCKING_MULTIPLE_READ_RESULT;
    public static ReadResult MOCKING_READ_RESULT_FOR_QUERY;
    public static ReadResult MOCKING_READ_RESULT_FOR_QUERY_COLLECTION;
    public static String RESPONSE_FOR_TLDB;
    public static String RESPONSE_FOR_TLDB_COLLECTION;
    public static WorldviewBatchWriteResult MOCKING_BATCH_WRITE_RESULT;
    public static WorldviewBatchWriteResult MOCKING_SINGLE_BATCH_WRITE_RESULT;
    public static WorldviewBatchWriteResult MOCKING_SINGLE_BATCH_DELETE_RESULT;
    public static ReadResult MOCKING_SCAN_RESULT;
    public static ReadResult MOCKING_QUERY_RESULT;
    public static String MOCKING_GET_SCHEMA;
    private boolean enableMetrics = false;
    private MetricUtil metricUtil = null;

    public TLDatabaseRxPositiveTestImp() {
        MOCKING_WRITE_RESULT = WriteResult.builder().withEntry(randomWriteResultEntry()).build();

        MOCKING_READ_RESULT = ReadResult.builder().addPrimaryKey(Guid.type1()).build();
        MOCKING_READ_RESULT.setDbTxId(1);

        MOCKING_DELETE_RESULT = new DeleteResult(randomKeys(1));

        MOCKING_MULTIPLE_WRITE_RESULT = WriteResult.builder()
                .withEntry(randomWriteResultEntry())
                .withEntry(randomWriteResultEntry())
                .build();

        MOCKING_MULTIPLE_WRITE_RESULT = WriteResult.builder()
                .withEntry(randomWriteResultEntry())
                .withEntry(randomWriteResultEntry())
                .build();

        MOCKING_MULTIPLE_READ_RESULT = ReadResult.builder()
                .addPrimaryKey(Guid.type1())
                .addPrimaryKey(Guid.type1())
                .build();
        MOCKING_MULTIPLE_READ_RESULT.setDbTxId(1);
        RESPONSE_FOR_TLDB = ResourceUtils.loadResource("data/tldb/response/responseFromTLDB.json");
        RESPONSE_FOR_TLDB_COLLECTION = ResourceUtils.loadResource("data/tldb/response/responseFromTLDBForCollection.json");

        MOCKING_READ_RESULT_FOR_QUERY = mockGetFromTLDB(List.of(RESPONSE_FOR_TLDB));
        MOCKING_READ_RESULT_FOR_QUERY_COLLECTION = mockGetFromTLDB(List.of(RESPONSE_FOR_TLDB_COLLECTION));

        MOCKING_SINGLE_BATCH_WRITE_RESULT = WorldviewBatchWriteResult.builder()
                .addDocument(randomWriteResultEntry())
                .build();

        MOCKING_SINGLE_BATCH_DELETE_RESULT = WorldviewBatchWriteResult.builder()
                .addDeleteKey(randomKey())
                .build();

        MOCKING_BATCH_WRITE_RESULT = WorldviewBatchWriteResult.builder()
                .addDocument(randomWriteResultEntry())
                .addDocument(randomWriteResultEntry())
                .addDeleteKey(randomKey())
                .addDeleteKey(randomKey())
                .build();

        MOCKING_SCAN_RESULT = ReadResult.builder()
                .addPrimaryKey(Guid.type1())
                .addPrimaryKey(Guid.type1())
                .build();
        MOCKING_SCAN_RESULT.setDbTxId(1);

        MOCKING_QUERY_RESULT = ReadResult.builder()
                .addPrimaryKey(Guid.type1())
                .addPrimaryKey(Guid.type1())
                .build();
        MOCKING_QUERY_RESULT.setDbTxId(1);

        MOCKING_GET_SCHEMA = ResourceUtils
                .loadResource("schemas/tldb/wv:dnp-user-schema:v1.json");
        this.enableMetrics = false;
    }

    private ReadResult mockGetFromTLDB(List<String> docsFromDb){
        ReadResult.Builder builder = ReadResult.builder();
        for (String doc : docsFromDb) {
            VPackSlice vPackSlice = VPackUtils.fromJson(doc);
            builder.addDocument(vPackSlice);
        }
        ReadResult readResult = builder.build();
        return readResult;
    }

    @Override
    public Single<WriteResult> insertOne(String s, WriteContext writeContext) {
        return Single.just(MOCKING_WRITE_RESULT);
    }

    @Override
    public Single<ReadResult> getOne(String s, ReadContext readContext) {
        return Single.just(MOCKING_READ_RESULT);
    }

    @Override
    public Single<ReadResult> getById(String s, Set<String> set, ReadContext readContext) {
        return Single.just(MOCKING_READ_RESULT);
    }

    @Override
    public Single<WriteResult> saveOne(String s, WriteContext writeContext) {
        return Single.just(MOCKING_WRITE_RESULT);
    }

    @Override
    public Single<DeleteResult> deleteOne(String s, WriteContext writeContext) {
        return Single.just(MOCKING_DELETE_RESULT);
    }

    @Override
    public Single<WriteResult> insertMany(List<String> list, WriteContext writeContext) {
        return Single.just(MOCKING_MULTIPLE_WRITE_RESULT);
    }

    @Override
    public Single<WorldviewBatchWriteResult> saveMany(TLDBWriteBatch tldbWriteBatch, WriteContext writeContext) {
        return Single.just(MOCKING_BATCH_WRITE_RESULT);
    }

    @Override
    public Single<WorldviewBatchWriteResult> saveMany(TLDBWriteBatch writeBatch, WriteContext context, Map<String, String> idToOperationMap) {
        return Single.just(MOCKING_BATCH_WRITE_RESULT);
    }

    @Override
    public Single<ReadResult> getMany(List<String> list, ReadContext readContext) {
        return Single.just(MOCKING_MULTIPLE_READ_RESULT);
    }

    @Override
    public Single<ReadResult> query(Query query, ReadContext readContext) {
        return Single.just(MOCKING_QUERY_RESULT);
    }

    @Override
    public Single<ReadResult> scan(@Nullable String s, int i, ReadContext readContext) {
        return Single.just(MOCKING_SCAN_RESULT);
    }

    @Override
    public Single<WriteResult> insertSchema(List<SchemaRegistryInfo> list, WriteContext writeContext) {
        return null;
    }

    @Override
    public Single<List<String>> listSchema() {
        return null;
    }

    @Override
    public Single<String> getSchema(String s, int i) {
        return Single.just(MOCKING_GET_SCHEMA);
    }

    @Override
    public Single<List<String>> getScopeIndexesFromPayload(String s, String s1, Map<String, String> map) {
        return Single.just(List.of("index1"));
    }

    @Override
    public Single<List<String>> getScopeIndexesFromQuery(com.tracelink.dnp.api.context.worldview.tldb.query.Query query,
                String s) {
        return Single.just(List.of("index1"));
    }

    @Override
    public ServerSchemaManager getSchemaManager() {
        return null;
    }

    @Override
    public void withMetricClient(MetricClient metricClient) {
        this.enableMetrics = true;

    }

    @Override
    public Map<String, IndexDef> getIndexDef(com.tracelink.dnp.api.context.worldview.tldb.query.Query query) {
        return null;
    }

    private WriteResultEntry randomWriteResultEntry() {
        return WriteResultEntry.builder()
                .withPrimaryKey(Guid.type1())
                .withPayload(Guid.type1())
                .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1)
                        .setSchemaId("wv:dnp-user-schema").build())
                .build();
    }

    private WriteResultEntry randomWriteResultEntryQueryScopeSchema() {
        return WriteResultEntry.builder()
                .withPrimaryKey(Guid.type1())
                .withPayload(Guid.type1())
                .withMetadata(Metadata.builder().setDbTxId(1).setDataVersion(1)
                        .setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build())
                .build();
    }

    public static String randomKey() {
        return Guid.type1();
    }

    public static List<String> randomKeys(int n) {
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            keys.add(randomKey());
        }
        return keys;
    }

    /**
     * A helper function to assert if the com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult
     * is equivalent to com.tracelink.wv.client.result.WorldviewBatchWriteResult
     * @param writeResult
     * @param batchWriteResult
     */
    public static void assertTargetWriteBatchResult(
            com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult writeResult,
            com.tracelink.wv.client.result.WorldviewBatchWriteResult batchWriteResult) {
        assertEquals(writeResult.documents().size(), batchWriteResult.getDocuments().size());
        for (int i = 0; i < batchWriteResult.getDocuments().size(); i++) {
            assertEquals(batchWriteResult.getDocuments().get(i).getPrimaryKey(),
                    writeResult.documents().get(i).primaryKey());
        }
    }

    /**
     * A helper function to assert if the com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult
     * is equivalent to com.tracelink.wv.client.result.WorldviewBatchWriteResult
     * @param deleteResult
     * @param batchWriteResult
     */
    public static void assertTargetDeleteBatchResult(
            com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult deleteResult,
            com.tracelink.wv.client.result.WorldviewBatchWriteResult batchWriteResult) {
        assertEquals(deleteResult.keys().size(), batchWriteResult.getDeletedKeys().size());
        for (int i = 0; i < batchWriteResult.getDocuments().size(); i++) {
            assertEquals(batchWriteResult.getDeletedKeys().get(i),
                    deleteResult.keys().get(i));
        }
    }

    /**
     * A helper function to assert if com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult
     * is equivalent to com.tracelink.wv.client.result.WriteResult
     * @param writeResult1
     * @param writeResult2
     */
    public static void assertTargetWriteResult(
            com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult writeResult1,
            com.tracelink.wv.client.result.WriteResult writeResult2) {
        assertEquals(writeResult1.documents().size(), writeResult2.getDocuments().size());
        for (int i = 0; i < writeResult2.getDocuments().size(); i++) {
            assertEquals(writeResult2.getDocuments().get(i).getPrimaryKey(),
                    writeResult1.documents().get(i).primaryKey());
        }
    }

    /**
     * A helper function to assert if the BatchWriteResult is equivalent to WorldviewBatchWriteResult
     * @param writeResult1
     * @param writeResult2
     */
    public static void assertTargetWriteResult(
            BatchWriteResult writeResult1,
            WorldviewBatchWriteResult writeResult2) {
        assertEquals(writeResult1.getDocuments().size(), writeResult2.getDocuments().size());
        for (int i = 0; i < writeResult2.getDocuments().size(); i++) {
            assertEquals(writeResult2.getDocuments().get(i).getPrimaryKey(),
                    writeResult1.getDocuments().get(i).primaryKey());
        }
    }

    /**
     * A helper function to assert if the com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult
     * is equivalent to com.tracelink.wv.client.result.ReadResult
     * @param readResult1
     * @param readResult2
     */
    public static boolean assertTargetReadResult(
            com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult readResult1,
            com.tracelink.wv.client.result.ReadResult readResult2) {
        assertEquals(readResult1.documents().size(), readResult2.getDocuments().size());
        for (int i = 0; i < readResult2.getDocuments().size(); i++) {
            assertEquals(readResult2.getDocuments().get(i).primaryKey().get(),
                    readResult1.documents().get(i).primaryKey().get());
        }
        // exception will be thrown if it's invalid
        return true;
    }

    /**
     * A helper function to assert if the com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult
     * is equivalent to com.tracelink.wv.client.result.DeleteResult
     * @param deleteResult1
     * @param deleteResult2
     */
    public static void assertTargetDeleteResult(
            com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult deleteResult1,
            com.tracelink.wv.client.result.DeleteResult deleteResult2) {
        assertEquals(deleteResult1.keys().size(), deleteResult2.getKeys().size());
        for (int i = 0; i < deleteResult2.getKeys().size(); i++) {
            assertEquals(deleteResult2.getKeys().get(i),
                    deleteResult1.keys().get(i));
        }
    }

}
