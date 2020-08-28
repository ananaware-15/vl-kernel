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
    public TLDBWriteBatch create(String json) throws Throwable {
        this.batch = batch.create(json).orElseThrow(e -> e);
        return this;
    }

    @HostAccess.Export
    public TLDBWriteBatch create(List<String> list) throws Throwable {
        this.batch = batch.create(list).orElseThrow(e -> e);
        return this;
    }

    @HostAccess.Export
    public TLDBWriteBatch update(String json) throws Throwable {
        this.batch = batch.update(json).orElseThrow(e -> e);
        return this;
    }

    @HostAccess.Export
    public TLDBWriteBatch update(List<String> list) throws Throwable {
        this.batch = batch.update(list).orElseThrow(e -> e);
        return this;
    }

    @HostAccess.Export
    public TLDBWriteBatch save(String json) throws Throwable {
        this.batch = batch.save(json).orElseThrow(e -> e);
        return this;
    }

    @HostAccess.Export
    public TLDBWriteBatch save(List<String> list) throws Throwable {
        this.batch = batch.save(list).orElseThrow(e -> e);
        return this;
    }

    @HostAccess.Export
    public TLDBWriteBatch delete(String json) throws Throwable {
        this.batch = batch.delete(json).orElseThrow(e -> e);
        return this;
    }

    @HostAccess.Export
    public TLDBWriteBatch delete(List<String> list) throws Throwable {
        this.batch = batch.delete(list).orElseThrow(e -> e);
        return this;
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
