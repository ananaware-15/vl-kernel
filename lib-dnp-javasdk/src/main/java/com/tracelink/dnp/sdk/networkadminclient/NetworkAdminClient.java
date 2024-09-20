package com.tracelink.dnp.sdk.networkadminclient;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.SolutionIdLookupException;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidresponsev1.NetworkAdministrationGetSolutionIdResponseV1;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidv1.NetworkAdministrationGetSolutionIdV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Document;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.NetworkAdministrationQueryServiceAssociatesSolutionResponseV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionv1.NetworkAdministrationQueryServiceAssociatesSolutionV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionv1.Predicate;
import com.tracelink.dnp.pojos.networkadministration.readnetworknoderesponsev1.NetworkAdministrationReadNetworkNodeResponseV1;
import com.tracelink.dnp.pojos.networkadministration.readnetworknodev1.NetworkAdministrationReadNetworkNodeV1;
import com.tracelink.dnp.pojos.networkadministration.resolveprocessnetworkresponsev1.NetworkAdministrationResolveProcessNetworkResponseV1;
import com.tracelink.dnp.pojos.networkadministration.resolveprocessnetworkv1.NetworkAdministrationResolveProcessNetworkV1;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;

import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.apache.commons.lang3.StringUtils.EMPTY;

public class NetworkAdminClient {
    private static final String APP_NAME = "network-administration";
    private static final String PROXY_APP_NAME = "network-administration-proxy";
    private static final String READ_NETWORK_NODE_EVENT_NAME = PROXY_APP_NAME + ":read-networkNode:v1";
    private static final String GET_SOLUTION_ID_EVENT_NAME = APP_NAME + ":get-solutionId:v1";

    private static final String RESOLVE_PROCESSNETWORK_EVENT_NAME = APP_NAME + ":resolve-processNetwork:v1";
    private static final String QUERY_SERVICE_ASSOCIATES_SOLUTION_SCHEMA =
            APP_NAME + ":query-serviceAssociatesSolution";
    public static final String QUERY_SERVICE_ASSOCIATES_SOLUTION_V1 = QUERY_SERVICE_ASSOCIATES_SOLUTION_SCHEMA + ":v1";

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
        return Try.success(generateGetSolutionIdRequest(appName, ownerId))
                .peek(req -> logger.debug("Sending request to NOS: {}", req))
                .flatMap(req -> eventClient.send(GET_SOLUTION_ID_EVENT_NAME, APP_NAME, req,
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
        return Single.fromCallable(() -> generateGetSolutionIdRequest(appName, ownerId))
                .doOnSuccess(req -> logger.debug("Sending request to NOS: {}" + req.toString()))
                .flatMap(req -> eventClientRx.send(GET_SOLUTION_ID_EVENT_NAME, APP_NAME, req,
                        NetworkAdministrationGetSolutionIdResponseV1.class))
                .doOnSuccess(resp -> logger.debug("Received response from NOS: {}" + resp.toString()))
                .map(NetworkAdministrationGetSolutionIdResponseV1::getSolutionId)
                .doOnError(ex -> logger.warn("Failed to retrieve Solution ID", ex));
    }

    private static NetworkAdministrationGetSolutionIdV1 generateGetSolutionIdRequest(String appName, String ownerId) {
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
        var req = generateQueryRequest(serviceId);
        logger.debug("Sending request to NOS to fetch solutionId: {}", req);
        return eventClient.send(QUERY_SERVICE_ASSOCIATES_SOLUTION_V1, APP_NAME, req,
                        NetworkAdministrationQueryServiceAssociatesSolutionResponseV1.class)
                .peek(resp -> logger.debug("Received response from NOS for associated serviceId: {}", resp))
                .flatMap(naaResponseObject -> {
                    List<Document> documents = naaResponseObject.getDocuments();
                    if (documents.isEmpty()) {
                        return Try.success(StringUtils.EMPTY);
                    } else if (documents.size() == 1) {
                        return Try.success(documents.stream().findFirst().get().getPayload().getData().getToId());
                    } else {
                        return Try.failure(new SolutionIdLookupException(
                                "Multiple ServiceSolutionAssembly objects found for service id: " + serviceId));
                    }
                })
                .onFailure(ex -> logger.error("Failed to retrieve Solution ID using ServiceID: " + serviceId, ex));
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

        var req = generateQueryRequest(serviceId);
        logger.debug("Sending request to NOS to fetch solutionId: {}", req);
        return eventClientRx.send(QUERY_SERVICE_ASSOCIATES_SOLUTION_V1, APP_NAME, req,
                        NetworkAdministrationQueryServiceAssociatesSolutionResponseV1.class)
                .doOnSuccess(resp -> logger.debug("Received response from NOS for associated serviceId: {}", resp))
                .map(naaResponseObject ->  {
                    List<Document> documents = naaResponseObject.getDocuments();
                    if (documents.isEmpty()) {
                        return StringUtils.EMPTY;
                    } else if (documents.size() == 1) {
                        return documents.stream().findFirst().get().getPayload().getData().getToId();
                    } else {
                        throw new SolutionIdLookupException(
                                "Multiple ServiceSolutionAssembly objects found for service id: " + serviceId);
                    }
                })
                .doOnError(ex -> logger.error("Failed to retrieve Solution ID using ServiceID: " + serviceId, ex));
    }

    /**
     * Fetches a network node for a network node ID. Caches the result for 90 days so it can be fetched very quickly
     * without needing to make an NAA call for the foreseeable future.
     *
     * @param context       Dnp Context
     * @param networkNodeId network node ID to read
     * @return networkNode information
     */
    public static Single<NetworkAdministrationReadNetworkNodeResponseV1> getNetworkNode(
            DnpContextRx context, String networkNodeId) {
        NetworkAdministrationReadNetworkNodeV1 request = new NetworkAdministrationReadNetworkNodeV1()
                .withId(networkNodeId);
        String cacheKey = String.join(":", READ_NETWORK_NODE_EVENT_NAME, networkNodeId);
        return context.worldview().memcached().get(cacheKey).toSingle("")
                .flatMap(cachedResult -> {
                    context.log().debug("GetNetworkNode cached result for ID: [{}] is: [{}]",
                            networkNodeId, cachedResult);
                    return StringUtils.isNotEmpty(cachedResult) ? Json.decodeValue(
                            cachedResult, NetworkAdministrationReadNetworkNodeResponseV1.class).toSingle()
                            : context.transport().events().send(READ_NETWORK_NODE_EVENT_NAME, PROXY_APP_NAME, request,
                                            NetworkAdministrationReadNetworkNodeResponseV1.class)
                                    .flatMap(response -> {
                                        context.log().debug("Received response from NOS for networkNodeId: [{}]",
                                                response);
                                        return Json.encode(response).toSingle()
                                                .flatMap(json -> context.worldview().memcached().set(
                                                                cacheKey, 7776000, json)
                                                        .map(ign -> response));
                                    });
                });
    }

    /**
     * Generate the Query Request with variable serviceId
     *
     * @param serviceId - serviceID
     * @return requestQuery
     */
    public static NetworkAdministrationQueryServiceAssociatesSolutionV1 generateQueryRequest(String serviceId) {
        NetworkAdministrationQueryServiceAssociatesSolutionV1 requestQuery =
                new NetworkAdministrationQueryServiceAssociatesSolutionV1()
                        .withPredicates(preparePredicates(serviceId))
                        .withMaximumResults(10000)
                        .withKeyFormat(NetworkAdministrationQueryServiceAssociatesSolutionV1.KeyFormat.OBJECT_ID);
        return requestQuery;
    }

    /**
     * Helper method to generate the resolveProcessNetworkRequest
     * @param appName           - app name
     * @param ownerId           - owner id
     * @param processNetworkId  - process network id
     * @return NetworkAdministrationResolveProcessNetworkV1 with parameters set
     */
    public static NetworkAdministrationResolveProcessNetworkV1 generateResolveProcessNetworkRequest(
            String appName, String ownerId, String processNetworkId) {
        return new NetworkAdministrationResolveProcessNetworkV1()
                .withProcessNetworkId(processNetworkId)
                .withAppName(appName)
                .withOwnerId(ownerId);
    }



    /**
     * This function allows the kernel to resolve processNetworks before making the call to redis
     * @param logger                - context logger
     * @param eventClient           - event client
     * @param appName               - app name
     * @param ownerId               - owner id
     * @param processNetworkId      - processNetwork
     * @return Try.success of processNetwork if resolved, else empty
     */
    public static Try<String> resolveProcessNetwork(ContextLogger logger, EventClient eventClient,
                                                    String appName, String ownerId, String processNetworkId) {
        // If we werent passed in a processNetwork, no need to resolve it. Just return empty string
        if (StringUtils.isEmpty(processNetworkId)) {
            return Try.success(EMPTY);
        } else {
            return Try.success(generateResolveProcessNetworkRequest(appName, ownerId, processNetworkId))
                    .peek(req -> logger.debug("Sending request to NOS: {}", req))
                    .flatMap(req -> eventClient.send(RESOLVE_PROCESSNETWORK_EVENT_NAME, APP_NAME, req,
                            NetworkAdministrationResolveProcessNetworkResponseV1.class)
                            .recoverWith(err -> {
                                if (err instanceof BadRequestException
                                        || err instanceof NotFoundException) {
                                    return Try.success(new NetworkAdministrationResolveProcessNetworkResponseV1());
                                }
                                return Try.failure(err);
                            }))
                    .map(resolveProcessNetworkResponseV1 -> {
                        if (StringUtils.equals(resolveProcessNetworkResponseV1.getProcessNetworkId(), processNetworkId)
                                && StringUtils.equals(resolveProcessNetworkResponseV1.getOwnerId(), ownerId)
                                && StringUtils.equals(resolveProcessNetworkResponseV1.getAppName(), appName)) {
                            return processNetworkId;
                        } else {
                            return EMPTY;
                        }
                    });

        }
    }

    /**
     * This function allows the kernel to resolve processNetworks before making the call to redis
     * @param logger                - context logger
     * @param eventClientRx         - event client
     * @param appName               - app name
     * @param ownerId               - owner id
     * @param processNetworkId      - processNetwork
     * @return Single of processNetwork if resolved, else empty
     */
    public static Single<String> resolveProcessNetwork(ContextLogger logger, EventClientRx eventClientRx,
                                                       String appName, String ownerId, String processNetworkId) {
        // If we werent passed in a processNetwork, no need to resolve it. Just return empty string
        if (StringUtils.isEmpty(processNetworkId)) {
            return Single.just(EMPTY);
        } else {
            return Single.fromCallable(() -> generateResolveProcessNetworkRequest(appName, ownerId, processNetworkId))
                    .flatMap(req -> eventClientRx.send(RESOLVE_PROCESSNETWORK_EVENT_NAME, APP_NAME, req,
                                    NetworkAdministrationResolveProcessNetworkResponseV1.class)
                            .onErrorResumeNext(err -> {
                                if (err instanceof BadRequestException
                                        || err instanceof NotFoundException) {
                                    return Single.just(new NetworkAdministrationResolveProcessNetworkResponseV1());
                                }
                                return Single.error(err);
                            }))
                    .map(resolveProcessNetworkResponseV1 -> {
                        if (StringUtils.equals(resolveProcessNetworkResponseV1.getProcessNetworkId(), processNetworkId)
                                && StringUtils.equals(resolveProcessNetworkResponseV1.getOwnerId(), ownerId)
                                && StringUtils.equals(resolveProcessNetworkResponseV1.getAppName(), appName)) {
                            return processNetworkId;
                        } else {
                            return EMPTY;
                        }
                    });

        }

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
        termObject.add(Term.builder()
                .setAttributeName("index-serviceId")
                .setComparisonOperator(ComparisonOperator.EQ)
                .setSchemaId(QUERY_SERVICE_ASSOCIATES_SOLUTION_SCHEMA)
                .setConstants(Lists.newArrayList(serviceId).toArray())
                .build());
        return termObject;

    }

}