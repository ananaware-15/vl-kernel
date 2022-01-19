package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;

public class DnpContextCache {

    private static DnpContextCache INSTANCE;
    private static Map<Integer, TLContext> contexts;
    private static TLContext context;

    private DnpContextCache() {
    }

    /**
     * Javadoc for the sake of it
     * @return DnpContextCache
     */
    public static synchronized DnpContextCache getInstance() {
        if (INSTANCE == null) {
            INSTANCE = new DnpContextCache();
        }
        return INSTANCE;
    }

    /**
     * Something
     * @param builder the builder
     * @return TLContext
     */
    public static synchronized TLContext getContextCache(DnpContextBuilder builder) {
        int bound = 1;
        if (contexts != null && contexts.size() >= 10) {
            System.out.println("Using context from cache");
            bound = (new Random()).nextInt(11);
        } else if (contexts != null) {
            System.out.println("Building context");
            bound = contexts.size() + 1;
            contexts.put(bound, builder.build().blockingGet());
        } else {
            System.out.println("Building context first time");
            contexts = new HashMap<>();
            contexts.put(bound, builder.build().blockingGet());
        }
        return contexts.get(bound);
    }

    /**
     * Something
     * @param builder the builder
     * @return TLContext
     */
    public static synchronized TLContext getContext(DnpContextBuilder builder) {
        if (context == null) {
            context = builder.build().blockingGet();
        }
        return context;
    }
}
