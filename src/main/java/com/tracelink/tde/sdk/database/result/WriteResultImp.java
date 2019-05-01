package com.tracelink.tde.sdk.database.result;

import com.tracelink.tde.api.database.result.WriteResult;
import com.tracelink.tde.api.database.result.WriteResultEntry;

import java.util.List;
import java.util.stream.Collectors;

public class WriteResultImp implements WriteResult {

    List<WriteResultEntryImp> entries;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImp from com.tracelink.wv.client.result.WriteResult writeResult.
     *
     * @param writeResult a WriteResult to be translated into WriteResultImp
     */
    public WriteResultImp(com.tracelink.wv.client.result.WriteResult writeResult) {
        entries = writeResult
                    .getEntries()
                    .stream()
                    .map(writeResultEntry -> new WriteResultEntryImp(writeResultEntry))
                    .collect(Collectors.toList());
    }

    @Override
    public List<? extends WriteResultEntry> entries() {
        return entries;
    }


}
