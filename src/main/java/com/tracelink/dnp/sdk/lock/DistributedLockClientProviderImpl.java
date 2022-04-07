package com.tracelink.dnp.sdk.lock;

import com.tracelink.dnp.adminutils.lock.DistributedLockClient;
import com.tracelink.dnp.adminutils.lock.DistributedLockClientProvider;

public class DistributedLockClientProviderImpl implements DistributedLockClientProvider {


    /**
     * Get a DistributedLockClient
     *
     * @return DistributedLockClient DistributedLockClient
     */
    @Override
    public DistributedLockClient getClient() {

        return new DistributedLockClientImpl();
    }

}
