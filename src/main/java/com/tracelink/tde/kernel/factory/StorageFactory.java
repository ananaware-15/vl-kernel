package com.tracelink.tde.kernel.factory;

import com.tracelink.tde.kernel.InMemoryStorageImpl;
import com.tracelink.tde.kernel.Storage;

/**
     * @author schitnis on 2019-01-31
     */
public class StorageFactory {

    public static Storage getInMemoryBasedFactory() {
        return new InMemoryStorageImpl();
    }

}
