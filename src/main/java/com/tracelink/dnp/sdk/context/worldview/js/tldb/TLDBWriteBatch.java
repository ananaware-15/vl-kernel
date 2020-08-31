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

    /**
     * Adds create operation to batch write.
     * @param json - The json to create.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch create(String json) throws Throwable {
        this.batch = batch.create(json).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds create operation to batch write.
     * @param list - The list to create.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch create(List<String> list) throws Throwable {
        this.batch = batch.create(list).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds create operation to batch write.
     * @param json - The json to create.
     * @param writeContext - The write context.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch create(String json, TLDBWriteContext writeContext) throws Throwable {
        this.batch = batch.create(json, writeContext.toWriteOptions()).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds create operation to batch write.
     * @param list - The list to create.
     * @param writeContext - The write context.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch create(List<String> list, TLDBWriteContext writeContext) throws Throwable {
        this.batch = batch.create(list, writeContext.toWriteOptions()).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds update operation to batch write.
     * @param json - The json to update.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch update(String json) throws Throwable {
        this.batch = batch.update(json).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds update operation to batch write.
     * @param list - The list to update.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch update(List<String> list) throws Throwable {
        this.batch = batch.update(list).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds update operation to batch write.
     * @param json - The json to update.
     * @param writeContext - The write context.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch update(String json, TLDBWriteContext writeContext) throws Throwable {
        this.batch = batch.update(json, writeContext.toWriteOptions()).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds update operation to batch write.
     * @param list - The list to update.
     * @param writeContext - The write context.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch update(List<String> list, TLDBWriteContext writeContext) throws Throwable {
        this.batch = batch.update(list, writeContext.toWriteOptions()).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds save operation to batch write.
     * @param json - The json to save.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch save(String json) throws Throwable {
        this.batch = batch.save(json).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds save operation to batch write.
     * @param list - The list to save.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch save(List<String> list) throws Throwable {
        this.batch = batch.save(list).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds save operation to batch write.
     * @param json - The json to save.
     * @param writeContext - The write context.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch save(String json, TLDBWriteContext writeContext) throws Throwable {
        this.batch = batch.save(json, writeContext.toWriteOptions()).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds save operation to batch write.
     * @param list - The list to save.
     * @param writeContext - The write context.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch save(List<String> list, TLDBWriteContext writeContext) throws Throwable {
        this.batch = batch.save(list, writeContext.toWriteOptions()).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds delete operation to batch write.
     * @param json - The json to delete.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch delete(String json) throws Throwable {
        this.batch = batch.delete(json).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds delete operation to batch write.
     * @param list - The list to delete.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch delete(List<String> list) throws Throwable {
        this.batch = batch.delete(list).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds delete operation to batch write.
     * @param json - The json to delete.
     * @param writeContext - The write context.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch delete(String json, TLDBWriteContext writeContext) throws Throwable {
        this.batch = batch.delete(json, writeContext.toWriteOptions()).orElseThrow(e -> e);
        return this;
    }

    /**
     * Adds delete operation to batch write.
     * @param list - The list to delete.
     * @param writeContext - The write context.
     * @return - TLDBWriteBatch
     * @throws Throwable - The throwable error.
     */
    @HostAccess.Export
    public TLDBWriteBatch delete(List<String> list, TLDBWriteContext writeContext) throws Throwable {
        this.batch = batch.delete(list, writeContext.toWriteOptions()).orElseThrow(e -> e);
        return this;
    }
}
