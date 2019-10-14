package com.tracelink.dnp.sdk.prefixlookup;

import com.tracelink.dnp.api.context.PrefixLookupManager;

public class PrefixLookupRegistry {

    private static PrefixLookupManager prefixLookupManager = null;

    public static PrefixLookupManager getPrefixLookupManager() {
        return prefixLookupManager;
    }

    public static void setPrefixLookupManager(PrefixLookupManager prefixLookupManager) {
        PrefixLookupRegistry.prefixLookupManager = prefixLookupManager;
    }
}
