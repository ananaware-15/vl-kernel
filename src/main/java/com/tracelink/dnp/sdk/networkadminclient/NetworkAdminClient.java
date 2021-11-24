package com.tracelink.dnp.sdk.networkadminclient;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidresponsev1.NetworkAdministrationGetSolutionIdResponseV1;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidv1.NetworkAdministrationGetSolutionIdV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.NetworkAdministrationQueryServiceAssociatesSolutionResponseV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionv1.NetworkAdministrationQueryServiceAssociatesSolutionV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionv1.Predicate;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;

public class NetworkAdminClient {
    private static final String APP_NAME = "network-administration";
    private static final String EVENT_NAME = APP_NAME + ":get-solutionId:v1";
    private static final String QUERY_EVENT_NAME = APP_NAME + ":query-serviceAssociatesSolution:v1";

    /**
     * Call the get-solution-id handler in NAA (RX).
     *
     * @param appName     - App Name
     * @param ownerId     - Owner ID
     * @param eventClient - Non-RX Event Client
     * @param logger      - Context logger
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
                .onFailure(ex -> logger.warn("Failed to retrieve Solution ID", ex));
    }

    /**
     * Call the get-solution-id handler in NAA (RX).
     *
     * @param appName       - App Name
     * @param ownerId       - Owner ID
     * @param eventClientRx - RX Event Client
     * @param logger        - Context logger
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
                .doOnError(ex -> logger.warn("Failed to retrieve Solution ID", ex));
    }

    private static NetworkAdministrationGetSolutionIdV1 generateRequest(String appName, String ownerId) {
        return new NetworkAdministrationGetSolutionIdV1().withApplicationName(appName).withOwnerId(ownerId);
    }

    /**
     * Call the query-serviceAssociatesSolution handler in NAA (non-RX).
     *
     * @param serviceId   - Target Service ID
     * @param eventClient - Non-RX Event Client
     * @param logger      - Context logger
     * @return The Solution ID
     */

    public static Try<String> getSolutionIdUsingServiceId(String serviceId,
                                                          EventClient eventClient,
                                                          ContextLogger logger) {
        return Try.success(generateQueryRequest(serviceId))
                .peek(req -> logger.debug("Sending request to NOS to fetch solutionId: {}", req))
                .flatMap(req -> eventClient.send(QUERY_EVENT_NAME, APP_NAME, req,
                        NetworkAdministrationQueryServiceAssociatesSolutionResponseV1.class))
                .peek(resp -> logger.debug("Received response from NOS for associated serviceId: {}", resp))
                .map(naaResponseObject -> {
                    return naaResponseObject.getDocuments().isEmpty() ? StringUtils.EMPTY
                            : naaResponseObject.getDocuments().get(0).getPayload().getData().getToId();
                })
                .onFailure(ex -> logger.error("Failed to retrieve Solution ID using ServiceID:{}", ex));
    }

    /**
     * Call the query-serviceAssociatesSolution handler in NAA (RX).
     *
     * @param serviceId     - Target serviceID
     * @param eventClientRx - RX Event Client
     * @param logger        - Context logger
     * @return The Solution ID
     */

    public static Single<String> getSolutionIdUsingServiceId(String serviceId,
                                                             EventClientRx eventClientRx,
                                                             ContextLogger logger) {
        return Single.fromCallable(() -> generateQueryRequest(serviceId))
                .doOnSuccess(req -> logger.debug("Sending request to NOS to fetch solutionId: {}", req))
                .flatMap(req -> eventClientRx.send(QUERY_EVENT_NAME, APP_NAME, req,
                        NetworkAdministrationQueryServiceAssociatesSolutionResponseV1.class))
                .doOnSuccess(resp -> logger.debug("Received response from NOS for associated serviceId: {}", resp))
                .map(naaResponseObject -> naaResponseObject.getDocuments().isEmpty() ? StringUtils.EMPTY
                        : naaResponseObject.getDocuments().get(0).getPayload().getData().getToId())
                .doOnError(ex -> logger.error("Failed to retrieve Solution ID using ServiceID:{}", ex));
    }

    /**
     * Generate the Query Request with variable serviceId
     *
     * @param serviceId - serviceID
     * @return requestQuery
     */
    private static NetworkAdministrationQueryServiceAssociatesSolutionV1 generateQueryRequest(String serviceId) {
        NetworkAdministrationQueryServiceAssociatesSolutionV1 requestQuery =
                new NetworkAdministrationQueryServiceAssociatesSolutionV1()
                        .withPredicates(preparePredicates(serviceId))
                        .withMaximumResults(10000)
                        .withKeyFormat(NetworkAdministrationQueryServiceAssociatesSolutionV1.KeyFormat.OBJECT_ID);
        return requestQuery;
    }

    /**
     * Prepare Predicate with variable serviceId
     *
     * @param serviceId - serviceID
     * @return requestPredicate
     */
    public static List<Predicate> preparePredicates(String serviceId) {
        ArrayList<Predicate> requestPredicate = new ArrayList<>();
        Predicate predicates = new Predicate().withLogicalOperator(Predicate.LogicalOperator.TRUE)
                .withClauses(prepareTerm(serviceId));
        requestPredicate.add(predicates);
        return requestPredicate;
    }

    /**
     * Prepare Term with variable serviceId
     *
     * @param serviceId - serviceID
     * @return termObject
     */
    public static List<Object> prepareTerm(String serviceId) {
        List<Object> termObject = new ArrayList<>();
        String schemaId = "network-administration:query-serviceAssociatesSolution";
        String attributeName = "indexFromId";
        termObject.add(Term.builder()
                .setAttributeName(attributeName)
                .setComparisonOperator(ComparisonOperator.IN)
                .setSchemaId(schemaId)
                .setConstants(Lists.newArrayList(serviceId).toArray())
                .build());
        return termObject;

    }

}