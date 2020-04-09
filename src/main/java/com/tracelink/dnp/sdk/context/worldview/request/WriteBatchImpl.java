package com.tracelink.dnp.sdk.context.worldview.request;

import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteOptions;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.api.WorldviewWriteBatch;
import com.tracelink.wv.client.api.WorldviewWriteOptions;
import com.tracelink.wv.client.impl.WorldviewWriteBatchImpl;

import java.util.List;

import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKey;
import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveKeys;

public class WriteBatchImpl implements WriteBatch {
    private static final WorldviewWriteOptions DEFAULT_WV_OPTION = new WorldviewWriteOptions();
    private WorldviewWriteBatch batch;

    public WriteBatchImpl() {
        batch = new WorldviewWriteBatchImpl();
    }

    @Override
    public Try<WriteBatch> create(String json) {
        return batch.create(json, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> create(String json, WriteOptions writeOptions) {
        return batch.create(json, toWorldviewWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> create(List<String> list) {
        return batch.create(list, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> create(List<String> list, WriteOptions writeOptions) {
        return batch.create(list, toWorldviewWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(String json) {
        return batch.update(json, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(String json, WriteOptions writeOptions) {
        return batch.update(json, toWorldviewWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(List<String> list) {
        return batch.update(list, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> update(List<String> list, WriteOptions writeOptions) {
        return batch.update(list, toWorldviewWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(String json) {
        return batch.save(json, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(String json, WriteOptions writeOptions) {
        return batch.save(json, toWorldviewWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(List<String> list) {
        return batch.save(list, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> save(List<String> list, WriteOptions writeOptions) {
        return batch.save(list, toWorldviewWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> delete(String key) {
        key = toEffectiveKey(key);
        return batch.delete(key, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> delete(String key, WriteOptions writeOptions) {
        key = toEffectiveKey(key);
        return batch.delete(key, toWorldviewWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> delete(List<String> list) {
        list = toEffectiveKeys(list);
        return batch.delete(list, DEFAULT_WV_OPTION)
                .map(wvBatch -> this);
    }

    @Override
    public Try<WriteBatch> delete(List<String> list, WriteOptions writeOptions) {
        list = toEffectiveKeys(list);
        return batch.delete(list, toWorldviewWriteOptions(writeOptions))
                .map(wvBatch -> this);
    }

    private static WorldviewWriteOptions toWorldviewWriteOptions(WriteOptions options) {
        WorldviewWriteOptions wvOptions = new WorldviewWriteOptions();
        wvOptions.setSkipVerChk(options.isSkipVerChk());
        wvOptions.setCreateIfNotExist(options.isCreateIfNotExist());
        return wvOptions;
    }

    public WorldviewWriteBatch toWorldviewWriteBatch() {
        return batch;
    }
}
