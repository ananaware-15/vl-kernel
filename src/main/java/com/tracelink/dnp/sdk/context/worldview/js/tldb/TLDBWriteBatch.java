package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import org.graalvm.polyglot.HostAccess;

import java.util.List;

public class TLDBWriteBatch {

    WriteBatch batch;

    public TLDBWriteBatch(WriteBatch batch) {
        this.batch = batch;
    }

    public WriteBatch getWriteBatch() {
        return this.batch;
    }

    @HostAccess.Export
    public WriteBatch create(String json) throws Throwable {
        return batch.create(json).orElseThrow(e -> e);
    }

    @HostAccess.Export
    public WriteBatch create(List<String> list) throws Throwable {
        return batch.create(list).orElseThrow(e -> e);
    }

    @HostAccess.Export
    public WriteBatch update(String json) throws Throwable {
        return batch.update(json).orElseThrow(e -> e);
    }

    @HostAccess.Export
    public WriteBatch update(List<String> list) throws Throwable {
        return batch.update(list).orElseThrow(e -> e);
    }

    @HostAccess.Export
    public WriteBatch save(String json) throws Throwable {
        return batch.save(json).orElseThrow(e -> e);
    }

    @HostAccess.Export
    public WriteBatch save(List<String> list) throws Throwable {
        return batch.save(list).orElseThrow(e -> e);
    }

    @HostAccess.Export
    public WriteBatch delete(String json) throws Throwable {
        return batch.delete(json).orElseThrow(e -> e);
    }

    @HostAccess.Export
    public WriteBatch delete(List<String> list) throws Throwable {
        return batch.delete(list).orElseThrow(e -> e);
    }

    // TODO: Expose Batch Write WriteOptions methods
//    Try<WriteBatch> create(String var1, WriteOptions var2);
//    Try<WriteBatch> create(List<String> var1, WriteOptions var2);
//    Try<WriteBatch> update(String var1, WriteOptions var2);
//    Try<WriteBatch> update(List<String> var1, WriteOptions var2);
//    Try<WriteBatch> save(String var1, WriteOptions var2);
//    Try<WriteBatch> save(List<String> var1, WriteOptions var2);
//    Try<WriteBatch> delete(String var1, WriteOptions var2);
//    Try<WriteBatch> delete(List<String> var1, WriteOptions var2);
}
