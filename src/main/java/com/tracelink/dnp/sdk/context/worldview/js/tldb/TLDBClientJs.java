package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.sdk.context.js.JsPromisify;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.HostAccess;

/**
 * The TLDB javascript client.
 */
public class TLDBClientJs {
    private TLDBClientRx tldbClient;
    private final JsPromisify jsPromisify;

    /**
     * Initializes the TLDB javascript client.
     * @param tldbClientRx - The Rx TLDB client.
     * @param jsPromisify - The javascript promise transformer.
     */
    public TLDBClientJs(
            TLDBClientRx tldbClientRx,
            JsPromisify jsPromisify) {
        this.tldbClient = tldbClientRx;
        this.jsPromisify = jsPromisify;
    }

    @HostAccess.Export
    public Value createReadContext() {
        return Value.asValue(new TLDBReadContext());
    }

    @HostAccess.Export
    public Value createWriteContext() {
        return Value.asValue(new TLDBWriteContext());
    }

    @HostAccess.Export
    public Value getOne(String value, TLDBReadContext readContext) {
        var result = this.tldbClient.getOne(value, toReadContext(readContext));
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value insertOne(String value, TLDBWriteContext writeContext) {
        var result = this.tldbClient.insertOne(value, toWriteContext(writeContext));
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value saveOne(String value, TLDBWriteContext writeContext) {
        var result = this.tldbClient.saveOne(value, toWriteContext(writeContext));
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value deleteOne(String value, TLDBWriteContext writeContext) {
        var result = this.tldbClient.deleteOne(value, toWriteContext(writeContext));
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value getOneLatest(String value, TLDBReadContext readContext) {
        var result = this.tldbClient.getOneLatest(value, toReadContext(readContext));
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value scan(String value, int count, TLDBReadContext readContext) {
        var result = this.tldbClient.scan(value, count, toReadContext(readContext));
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value scanLatest(String value, int count, TLDBReadContext readContext) {
        var result = this.tldbClient.scanLatest(value, count, toReadContext(readContext));
        return jsPromisify.toPromiseJson(result);
    }

    // TODO: Expose tldb methods

//    Single<WriteResult> insertMany(List<String> var1, WriteContext var2);
//
//    Single<WriteResult> saveMany(List<String> var1, WriteContext var2);
//
//    Single<DeleteResult> deleteMany(List<String> var1, WriteContext var2);
//
//    Single<BatchWriteResult> batchWrite(WriteBatch var1, WriteContext var2);
//
//    Single<ReadResult> getMany(List<String> var1, ReadContext var2);
//
//    Single<ReadResult> getManyLatest(List<String> var1, ReadContext var2);
//
//    Single<ReadResult> query(Query var1, ReadContext var2);
//
//    Single<ReadResult> queryLatest(Query var1, ReadContext var2);

    private ReadContext toReadContext(TLDBReadContext tldbContext) {
        // Converts external TLDB Read Context to internal
        return ReadContext.builder()
                .setKeyOnly(tldbContext.isKeyOnly())
                .setResultFields(tldbContext.getResultFields())
                .build();
    }

    private WriteContext toWriteContext(TLDBWriteContext tldbContext) {
        // Converts external TLDB Write Context to internal
        return WriteContext.builder()
                .setSkipVerChk(tldbContext.isSkipVerChk())
                .build();
    }
}
