package com.tracelink.tde.sdk.database.result;

import com.tracelink.tde.api.database.result.ReadResult;
import com.tracelink.tde.api.database.result.ReadResultEntry;

import java.util.List;
import java.util.stream.Collectors;

public class WorldviewReadResultImpl implements ReadResult {

    List<String> keys;
    List<ReadResultEntry> documents;
    String pagingInfo;

    /**
     * Constructor.
     * Create a ReadResultImpl instance from com.tracelink.wv.client.result.ReadResult.
     *
     * @param readResult a ReadResult to be translated into ReadResultImpl
     */
    public WorldviewReadResultImpl(com.tracelink.wv.client.result.ReadResult readResult) {
        this.keys = readResult.getKeys();
        this.documents = readResult.getDocuments().stream()
                .map(WorldviewReadResultEntryImpl::new)
                .collect(Collectors.toList());
        this.pagingInfo = readResult.getPagingInfo();
    }

    @Override
    public List<String> keys() {
        return keys;
    }

    @Override
    public List<ReadResultEntry> documents() {
        return documents;
    }

    @Override
    public String pagingInfo() {
        return pagingInfo;
    }
}
