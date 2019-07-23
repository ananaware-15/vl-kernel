package com.tracelink.tde.sdk.database.result;

import com.tracelink.tde.api.database.result.DeleteResult;

import java.util.List;

public class WorldviewDeleteResultImpl implements DeleteResult {


    List<String> ids;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from com.tracelink.wv.client.result.DeleteResult DeleteResult.
     *
     * @param deleteResult a DeleteResult to be translated into DeleteResultImpl
     */
    public WorldviewDeleteResultImpl(com.tracelink.wv.client.result.DeleteResult deleteResult) {
        ids = deleteResult.getIds();
    }

    @Override
    public List<String> ids() {
        return ids;
    }
}
