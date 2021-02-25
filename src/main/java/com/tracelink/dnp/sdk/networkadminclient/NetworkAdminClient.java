package com.tracelink.dnp.sdk.networkadminclient;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidresponsev1.NetworkAdministrationGetSolutionIdResponseV1;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidv1.NetworkAdministrationGetSolutionIdV1;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

public class NetworkAdminClient {

    private static final String APP_NAME = "network-administration";
    private static final String EVENT_NAME = APP_NAME + ":get-solutionId:v1";

    /**
     * Call the get-solution-id handler in NAA (RX).
     *
     * @param appName           - App Name
     * @param ownerId           - Owner ID
     * @param eventClient       - Non-RX Event Client
     * @param logger            - Context logger
     * @return The Solution ID
     */
    public static Try<String> getSolutionId(String appName,
                                            String ownerId,
                                            EventClient eventClient,
                                            ContextLogger logger) {
        return Try.success(generateRequest(appName, ownerId))
                  .peek(req -> logger.debug("Sending request to NOS: {}", req))
                  .flatMap(req -> eventClient.send(EVENT_NAME, APP_NAME, req,
                                                   NetworkAdministrationGetSolutionIdResponseV1.class))
                  .peek(resp -> logger.debug("Received response from NOS: {}", resp))
                  .map(NetworkAdministrationGetSolutionIdResponseV1::getSolutionId)
                  .onFailure(ex -> logger.error("Failed to retrieve Solution ID", ex));
    }

    /**
     * Call the get-solution-id handler in NAA (RX).
     *
     * @param appName           - App Name
     * @param ownerId           - Owner ID
     * @param eventClientRx     - RX Event Client
     * @param logger            - Context logger
     * @return The Solution ID
     */
    public static Single<String> getSolutionId(String appName,
                                               String ownerId,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger) {
        return Single.fromCallable(() -> generateRequest(appName, ownerId))
                     .doOnSuccess(req -> logger.debug("Sending request to NOS: {}" + req.toString()))
                     .flatMap(req -> eventClientRx.send(EVENT_NAME, APP_NAME, req,
                                                        NetworkAdministrationGetSolutionIdResponseV1.class))
                     .doOnSuccess(resp -> logger.debug("Received response from NOS: {}" + resp.toString()))
                     .map(NetworkAdministrationGetSolutionIdResponseV1::getSolutionId)
                     .doOnError(ex -> logger.error("Failed to retrieve Solution ID", ex));
    }

    private static NetworkAdministrationGetSolutionIdV1 generateRequest(String appName, String ownerId) {
        return new NetworkAdministrationGetSolutionIdV1().withApplicationName(appName).withOwnerId(ownerId);
    }
}
