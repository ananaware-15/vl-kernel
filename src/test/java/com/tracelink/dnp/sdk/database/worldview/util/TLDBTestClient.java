package com.tracelink.dnp.sdk.database.worldview.util;

import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;

public class TLDBTestClient<T> {

    public T internalClient;

    public TLDBTestClient(T internalClient) {
        this.internalClient = internalClient;
    }

    public WriteResult insertOne(String json, WriteContext context) {
        if (internalClient instanceof TLDBClient) {
            return ((TLDBClient) internalClient).insertOne(json, context).get();
        } else if (internalClient instanceof TLDBClientRx) {
            return ((TLDBClientRx) internalClient).insertOne(json, context).blockingGet();
        } else {
            throw new ClassCastException("Unsupported class for TLDBTestClient.");
        }
    }
}
