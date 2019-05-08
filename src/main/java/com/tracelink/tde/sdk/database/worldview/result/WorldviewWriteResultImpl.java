package com.tracelink.tde.sdk.database.worldview.result;

import com.tracelink.tde.api.database.result.WriteResult;
import com.tracelink.tde.api.database.result.WriteResultEntry;

import java.util.List;
import java.util.stream.Collectors;

public class WorldviewWriteResultImpl implements WriteResult {

    List<WorldviewWriteResultEntryImpl> entries;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from com.tracelink.wv.client.result.WriteResult writeResult.
     *
     * @param writeResult a WriteResult to be translated into WriteResultImpl
     */
    public WorldviewWriteResultImpl(com.tracelink.wv.client.result.WriteResult writeResult) {
        entries = writeResult
                    .getEntries()
                    .stream()
                    .map(writeResultEntry -> new WorldviewWriteResultEntryImpl(writeResultEntry))
                    .collect(Collectors.toList());
    }

    @Override
    public List<? extends WriteResultEntry> entries() {
        return entries;
    }


}
