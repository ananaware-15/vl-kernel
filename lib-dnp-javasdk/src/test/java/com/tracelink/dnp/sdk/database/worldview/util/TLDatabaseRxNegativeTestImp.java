package com.tracelink.dnp.sdk.database.worldview.util;

import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.result.DeleteResult;
import com.tracelink.wv.client.result.ReadResult;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import com.tracelink.wv.client.result.WriteResult;
import com.tracelink.wv.utils.common.model.context.ReadContext;
import com.tracelink.wv.utils.common.model.context.WriteContext;
import com.tracelink.wv.utils.common.model.query.Query;
import com.tracelink.wv.utils.common.schema.IndexDef;
import com.tracelink.wv.utils.common.schema.ServerSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import io.reactivex.Single;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A test class for negative TLDB client unit tests.
 * It is only used for NEGATIVE TESTS.
 * This class implements TLDatabaseRx, and will throw given exceptions.
 */
public class TLDatabaseRxNegativeTestImp implements TLDatabaseRx {

    public static String INSERT_ONE_ERROR_MSG = "Expected mocking error for negative tests for insertOne()";
    public static String GET_ONE_ERROR_MSG = "Expected mocking error for negative tests for getOne()";
    public static String GET_BY_ID_ERROR_MSG = "Expected mocking error for negative tests for getById()";
    public static String SAVE_ONE_ERROR_MSG = "Expected mocking error for negative tests for saveOne()";
    public static String DELETE_ONE_ERROR_MSG = "Expected mocking error for negative tests for deleteOne()";
    public static String INSERT_MANY_ERROR_MSG = "Expected mocking error for negative tests for insertMany()";
    public static String SAVE_MANY_ERROR_MSG = "Expected mocking error for negative tests for saveMany()";
    public static String GET_MANY_ERROR_MSG = "Expected mocking error for negative tests for getMany()";
    public static String QUERY_ERROR_MSG = "Expected mocking error for negative tests for query()";
    public static String SCAN_ERROR_MSG = "Expected mocking error for negative tests for scan()";
    public static String INVALID_TRANSITION = "Invalid transition";
    public static String TRANSITION_FAILED = "The event saved changes to your object and transitioned, "
            + "but post-transition events failed.";
    private boolean enableMetrics = false;
    @Override
    public Single<WriteResult> insertOne(String s, WriteContext writeContext) {
        return Single.error(new InternalServerErrorException(INSERT_ONE_ERROR_MSG));
    }

    @Override
    public Single<ReadResult> getOne(String s, ReadContext readContext) {
        return Single.error(new InternalServerErrorException(GET_ONE_ERROR_MSG));
    }

    @Override
    public Single<ReadResult> getById(String s, Set<String> set, ReadContext readContext) {
        return Single.error(new InternalServerErrorException(GET_BY_ID_ERROR_MSG));
    }

    @Override
    public Single<WriteResult> saveOne(String s, WriteContext writeContext) {
        return Single.error(new InternalServerErrorException(SAVE_ONE_ERROR_MSG));
    }

    @Override
    public Single<DeleteResult> deleteOne(String s, WriteContext writeContext) {
        return Single.error(new InternalServerErrorException(DELETE_ONE_ERROR_MSG));
    }

    @Override
    public Single<WriteResult> insertMany(List<String> list, WriteContext writeContext) {
        return Single.error(new InternalServerErrorException(INSERT_MANY_ERROR_MSG));
    }

    @Override
    public Single<WorldviewBatchWriteResult> saveMany(TLDBWriteBatch tldbWriteBatch, WriteContext writeContext) {
        return Single.error(new InternalServerErrorException(SAVE_MANY_ERROR_MSG));
    }

    @Override
    public Single<WorldviewBatchWriteResult> saveMany(TLDBWriteBatch writeBatch, WriteContext context, Map<String, String> idToOperationMap) {
        return Single.error(new InternalServerErrorException(SAVE_MANY_ERROR_MSG));
    }

    @Override
    public Single<ReadResult> getMany(List<String> list, ReadContext readContext) {
        return Single.error(new InternalServerErrorException(GET_MANY_ERROR_MSG));
    }

    @Override
    public Single<ReadResult> query(Query query, ReadContext readContext) {
        return Single.error(new InternalServerErrorException(QUERY_ERROR_MSG));
    }

    @Override
    public Single<ReadResult> scan(@Nullable String s, int i, ReadContext readContext) {
        return Single.error(new InternalServerErrorException(SCAN_ERROR_MSG));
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
        return null;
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
    public Map<String, IndexDef> getIndexDef(com.tracelink.dnp.api.context.worldview.tldb.query.Query query) {
        return null;
    }

    @Override
    public ServerSchemaManager getSchemaManager() {
        return null;
    }

    @Override
    public void withMetricClient(MetricClient metricClient) {
        this.enableMetrics = true;
    }
}
