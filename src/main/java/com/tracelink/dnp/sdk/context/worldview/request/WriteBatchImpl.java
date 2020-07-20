package com.tracelink.dnp.sdk.context.worldview.request;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteOptions;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDBWriteOptions;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKey;
import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKeys;

public class WriteBatchImpl implements WriteBatch {
    private static final TLDBWriteOptions DEFAULT_WV_OPTION = new TLDBWriteOptions();
    private Map<String, TLDBWriteOptions> deleteMap;
    private TLDBWriteBatch batch;

    public WriteBatchImpl() {
        batch = new TLDBWriteBatchImpl();
        deleteMap = new HashMap<>();
    }

    @Override
    public Try<WriteBatch> create(String json) {
        return batch.create(json, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> create(String json, WriteOptions writeOptions) {
        return batch.create(json, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> create(List<String> list) {
        return batch.create(list, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> create(List<String> list, WriteOptions writeOptions) {
        return batch.create(list, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(String json) {
        return batch.update(json, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(String json, WriteOptions writeOptions) {
        return batch.update(json, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(List<String> list) {
        return batch.update(list, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(List<String> list, WriteOptions writeOptions) {
        return batch.update(list, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(String json) {
        return batch.save(json, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(String json, WriteOptions writeOptions) {
        return batch.save(json, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(List<String> list) {
        return batch.save(list, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(List<String> list, WriteOptions writeOptions) {
        return batch.save(list, toTLDBWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> delete(String key) {
        return delete(Lists.newArrayList(key), DEFAULT_WV_OPTION);
    }

    @Override
    public Try<WriteBatch> delete(String key, WriteOptions writeOptions) {
        return delete(Lists.newArrayList(key), toTLDBWriteOptions(writeOptions));
    }

    @Override
    public Try<WriteBatch> delete(List<String> list) {
        return delete(list, DEFAULT_WV_OPTION);
    }

    @Override
    public Try<WriteBatch> delete(List<String> list, WriteOptions writeOptions) {
        return delete(list, toTLDBWriteOptions(writeOptions));
    }

    private Try<WriteBatch> delete(List<String> list, TLDBWriteOptions tldbWriteOptions) {
        return Try.ofNullable(list)
                .map(
                        deleteKeyList -> {
                            deleteKeyList.forEach(deleteKey -> deleteMap.put(deleteKey, tldbWriteOptions));
                            return deleteKeyList;
                        })
                .map(deleteKeyList -> this);
    }

    private static TLDBWriteOptions toTLDBWriteOptions(WriteOptions options) {
        TLDBWriteOptions wvOptions = new TLDBWriteOptions();
        wvOptions.setSkipVerChk(options.isSkipVerChk());
        wvOptions.setCreateIfNotExist(options.isCreateIfNotExist());
        return wvOptions;
    }

    public TLDBWriteBatch toTLDBWriteBatch() {
        addDeleteKeys2Batch();
        return batch;
    }

    private void addDeleteKeys2Batch() {
        deleteMap.forEach((deleteKey, options) -> batch.delete(toEffectiveKey(deleteKey), options));
        deleteMap.clear();
    }
}
