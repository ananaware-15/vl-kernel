package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;

interface AuthzTokenClientFactory {

    /**
     * Returns a new instance of TLAuthzTokenClient.
     *
     * @param logger     - Context logger
     * @param authzToken - AuthZ token
     * @return An initialized TLAuthzTokenClient instance
     */
    Try<TLAuthzTokenClient> getInstance(ContextLogger logger, String authzToken);
}
