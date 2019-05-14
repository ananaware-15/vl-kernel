package com.tracelink.tde.sdk.prefixlookup;

import com.tracelink.tde.api.context.PrefixLookupManager;

public class PrefixLookupRegistry {

    private static PrefixLookupManager prefixLookupManager = null;

    public static PrefixLookupManager getPrefixLookupManager() {
        return prefixLookupManager;
    }

    public static void setPrefixLookupManager(PrefixLookupManager prefixLookupManager) {
        PrefixLookupRegistry.prefixLookupManager = prefixLookupManager;
    }
}
