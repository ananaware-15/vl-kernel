package com.tracelink.dnp.sdk.networkadminclient;

import com.github.jknack.handlebars.Handlebars;
import com.github.jknack.handlebars.io.FileTemplateLoader;
import com.github.jknack.handlebars.io.TemplateLoader;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidresponsev1.NetworkAdministrationGetSolutionIdResponseV1;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidv1.NetworkAdministrationGetSolutionIdV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.NetworkAdministrationQueryServiceAssociatesSolutionResponseV1;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

public class NetworkAdminClient {
    private static final String APP_NAME = "network-administration";
    private static final String EVENT_NAME = APP_NAME + ":get-solutionId:v1";
    private static final String QUERY_EVENT_NAME = APP_NAME + ":query-serviceAssociatesSolution:v1";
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
                .onFailure(ex -> logger.warn("Failed to retrieve Solution ID", ex));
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
                .peek(req ->  logger.info("Sending request to NOS: {}", req))
                .flatMap(req -> eventClient.send(QUERY_EVENT_NAME, APP_NAME, req))
                .peek(resp -> logger.debug("Received response from NOS: {}", resp))
                .map(response -> Json.decodeValue(response,
                        NetworkAdministrationQueryServiceAssociatesSolutionResponseV1.class))
                .map(naaResponseObject -> naaResponseObject.getDocuments().isEmpty() ? StringUtils.EMPTY
                        : naaResponseObject.getDocuments().get(0).getPayload().getData().getToId())
                .onFailure(ex -> logger.warn("Failed to retrieve Solution ID using ServiceID", ex));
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
        /* Single.fromCallable(() -> {
                    System.out.println("Test");
                    generateQueryRequest(serviceId);
                    System.out.println("test2");
                    Thread.sleep(1000);
                    return "test3";} )
                .subscribeOn(Schedulers.io())
                .doOnError(ex -> System.out.println(ex))
                .subscribe(data -> System.out.println(data));
        return Single.just("abc"); */

       return Single.fromCallable(() ->
                    generateQueryRequest(serviceId))
                .doOnSuccess(req -> logger.debug("Sending request to NOS: {}" + req))
                .flatMap(req -> eventClientRx.send(QUERY_EVENT_NAME, APP_NAME, req))
                .doOnSuccess(resp -> logger.debug("Received response from NOS: {}" + resp))
                .map(response -> Json.decodeValue(response,
                        NetworkAdministrationQueryServiceAssociatesSolutionResponseV1.class))
                .map(naaResponseObject -> naaResponseObject.getDocuments().isEmpty() ? StringUtils.EMPTY
                        : naaResponseObject.getDocuments().get(0).getPayload().getData().getToId())
                .doOnError(ex -> logger.warn("Failed to retrieve Solution ID using ServiceID", ex));

    }

    private static String generateQueryRequest(String serviceId) {
        Map<String, String> paraMap = new HashMap<>();
        paraMap.put("serviceId", serviceId);
        String path = Objects.requireNonNull(NetworkAdminClient.class.getClassLoader().getResource("templates"))
                        .getPath();
        TemplateLoader loader = new FileTemplateLoader(path, ".hbs");
        Handlebars handlebars = new Handlebars(loader);
        handlebars.setPrettyPrint(true);
        return Try.of(() -> handlebars.compile("naa-query-template"))
                .mapTry(handle -> handle.apply(paraMap))
                .orElse(StringUtils.EMPTY);
    }


}