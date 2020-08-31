package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.context.js.JsPromisify;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.HostAccess;

import java.util.List;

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
    public Value createQuery() {
        return Value.asValue(new TLDBQuery());
    }

    @HostAccess.Export
    public Value createQueryPredicate() {
        return Value.asValue(new TLDBPredicate());
    }

    @HostAccess.Export
    public Value createQueryTerm() {
        return Value.asValue(new TLDBTerm());
    }

    @HostAccess.Export
    public Value getOne(String value, TLDBReadContext readContext) {
        var result = this.tldbClient.getOne(value, readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value insertOne(String value, TLDBWriteContext writeContext) {
        var result = this.tldbClient.insertOne(value, writeContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value saveOne(String value, TLDBWriteContext writeContext) {
        var result = this.tldbClient.saveOne(value, writeContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value deleteOne(String value, TLDBWriteContext writeContext) {
        var result = this.tldbClient.deleteOne(value, writeContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value getOneLatest(String value, TLDBReadContext readContext) {
        var result = this.tldbClient.getOneLatest(value, readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value scan(String value, int count, TLDBReadContext readContext) {
        var result = this.tldbClient.scan(value, count, readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value scanLatest(String value, int count, TLDBReadContext readContext) {
        var result = this.tldbClient.scanLatest(value, count, readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value query(TLDBQuery query, TLDBReadContext readContext) {
        var result = this.tldbClient.query(query.toInternal(), readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value queryLatest(TLDBQuery query, TLDBReadContext readContext) {
        var result = this.tldbClient.queryLatest(query.toInternal(), readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value getMany(List<String> values, TLDBReadContext readContext) {
        var result = this.tldbClient.getMany(values, readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value getManyLatest(List<String> values, TLDBReadContext readContext) {
        var result = this.tldbClient.getManyLatest(values, readContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value insertMany(List<String> values, TLDBWriteContext writeContext) {
        var result = this.tldbClient.insertMany(values, writeContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value saveMany(List<String> values, TLDBWriteContext writeContext) {
        var result = this.tldbClient.saveMany(values, writeContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value deleteMany(List<String> values, TLDBWriteContext writeContext) {
        var result = this.tldbClient.deleteMany(values, writeContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value batchWrite(TLDBWriteBatch batch, TLDBWriteContext writeContext) {
        var result = this.tldbClient.batchWrite(batch.getWriteBatch(), writeContext.toInternal());
        return jsPromisify.toPromiseJson(result);
    }

    @HostAccess.Export
    public Value createWriteBatch() throws DnpException {
        var batch = new TLDBWriteBatch(this.tldbClient.createWriteBatch());
        return Value.asValue(batch);
    }
}
