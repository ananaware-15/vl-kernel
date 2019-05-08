package com.tracelink.tde.sdk.database.worldview.result;

import com.tracelink.tde.api.database.result.ReadResult;

import java.util.List;

public class WorldviewReadResultImpl implements ReadResult {

    List<String> keys;
    List<String> documents;
    String pagingInfo;

    /**
     * Constructor.
     * Create a ReadResultImpl instance from com.tracelink.wv.client.result.ReadResult.
     *
     * @param readResult a ReadResult to be translated into ReadResultImpl
     */
    public WorldviewReadResultImpl(com.tracelink.wv.client.result.ReadResult readResult) {
        this.keys = readResult.getKeys();
        this.documents = readResult.getDocuments();
        this.pagingInfo = readResult.getPagingInfo();
    }

    @Override
    public List<String> keys() {
        return keys;
    }

    @Override
    public List<String> documents() {
        return documents;
    }

    @Override
    public String pagingInfo() {
        return pagingInfo;
    }
}
