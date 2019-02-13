package com.tracelink.dsnp.kernal.factory;

import com.tracelink.dsnp.kernal.InMemoryStorageImpl;
import com.tracelink.dsnp.kernal.Storage;

    /**
     * @author schitnis on 2019-01-31
     */
public class StorageFactory {

    public static Storage getInMemoryBasedFactory() {
        return new InMemoryStorageImpl();
    }

}
