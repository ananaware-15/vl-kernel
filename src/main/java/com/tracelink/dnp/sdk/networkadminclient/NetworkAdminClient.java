package com.tracelink.dnp.sdk.networkadminclient;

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
     * @param processNetworkId  - Process Network ID
     * @param eventClient       - Non-RX Event Client
     * @return The Solution ID
     */
    public static Try<String> getSolutionId(String appName,
                                            String ownerId,
                                            String processNetworkId,
                                            EventClient eventClient) {
        return Try.success(generateRequest(appName, ownerId, processNetworkId))
                  .flatMap(req -> eventClient.send(EVENT_NAME, APP_NAME, req,
                                                   NetworkAdministrationGetSolutionIdResponseV1.class))
                  .map(NetworkAdministrationGetSolutionIdResponseV1::getSolutionId);
    }

    /**
     * Call the get-solution-id handler in NAA (RX).
     *
     * @param appName           - App Name
     * @param ownerId           - Owner ID
     * @param processNetworkId  - Process Network ID
     * @param eventClientRx     - RX Event Client
     * @return The Solution ID
     */
    public static Single<String> getSolutionId(String appName,
                                               String ownerId,
                                               String processNetworkId,
                                               EventClientRx eventClientRx) {
        return Single.fromCallable(() -> generateRequest(appName, ownerId, processNetworkId))
                     .flatMap(req -> eventClientRx.send(EVENT_NAME, APP_NAME, req,
                                                        NetworkAdministrationGetSolutionIdResponseV1.class))
                     .map(NetworkAdministrationGetSolutionIdResponseV1::getSolutionId);
    }

    private static NetworkAdministrationGetSolutionIdV1 generateRequest(String appName,
                                                                        String ownerId,
                                                                        String processNetworkId) {
        return new NetworkAdministrationGetSolutionIdV1().withApplicationName(appName)
                                                         .withOwnerId(ownerId)
                                                         .withProcessNetworkId(processNetworkId);
    }
}
