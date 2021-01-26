package com.tracelink.dnp.sdk.networkadminclient;

import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

public class NetworkAdminClient {

    /**
     * TODO fill this in later
     *
     * @param appName       - App name
     * @param eventClient   - Event client
     * @return A Try containing the NetworkAdministrationGetSolutionIdResponseV1
     */
    public static Try<String> getSolutionId(String appName, EventClient eventClient) {
        // TODO above should accept NetworkAdministrationGetSolutionIdV1
        // TODO and return Try<NetworkAdministrationGetSolutionIdResponseV1>
        return Try.success("hi");
    }

    /**
     * TODO fill this in later
     *
     * @param appName       - App name
     * @param eventClientRx - Event client
     * @return A Single containing the NetworkAdministrationGetSolutionIdResponseV1
     */
    public static Single<String> getSolutionId(String appName, EventClientRx eventClientRx) {
        // TODO above should accept NetworkAdministrationGetSolutionIdV1
        // TODO and return Single<NetworkAdministrationGetSolutionIdResponseV1>
        return Single.just("hi");
    }
}
