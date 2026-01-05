
package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.tracelink.bedrock.utils.EmbeddingUtils;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.SemanticSearchQuery;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.model.index.IndexMode;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.IndexDef;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import io.reactivex.Single;

import java.util.Optional;
import java.util.Map;
import java.util.Objects;
import java.util.List;
import java.util.HashSet;
import java.util.ArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static software.amazon.awssdk.profiles.ProfileProperty.REGION;

public class SemanticSearchToOpenSearchQueryConverter {


    /**
     * @param query semantic search query
     * @param clientSchemaManager clientSchemaManager
     * @param tlCustomizationCache tlCustomizationCache
     * @param solutionId solutionId
     * @param tlRedisClient tlRedisClient
     * @param dnpContextRx dnpContextRx
     * @param contextLogger contextLogger
     * @return queryObject
     */
    public static Single<QueryObject> convertToQueryObject(SemanticSearchQuery query,
                                                           ClientSchemaManager clientSchemaManager,
                                                           TLCustomizationCache tlCustomizationCache,
                                                           String solutionId,
                                                           TLRedisClient tlRedisClient,
                                                           DnpContextRx dnpContextRx,
                                                           ContextLogger contextLogger) {

        return Single.fromCallable(() -> {
            ESQueryConverterUtils.validate(clientSchemaManager, tlCustomizationCache, solutionId, tlRedisClient);
            contextLogger.debug("SemanticSearchToOpenSearchQueryConverter.convertToQueryObject query : {}", query);

            String schemaId = Optional.ofNullable(query.getSchemaId())
                    .filter(id -> !id.isEmpty())
                    .orElseThrow(() -> new BadRequestException("Schema ID cannot be null or empty."));

            if (query.getMaximumResults() <= 0) {
                throw new BadRequestException("Maximum results must be greater than 0.");
            }

            String queryStringQueryValue = Optional.ofNullable(query.getFtsInfo().getValue())
                    .orElse(null);

            List<String> indexSubTypeValues = new ArrayList<>();
            // Identify subType value from the Query
            if (queryStringQueryValue != null && !queryStringQueryValue.isEmpty()) {
                indexSubTypeValues = ESQueryConverterUtils
                        .identifySubTypeValuesFromQuery(queryStringQueryValue);
            }

            Schema schema = ESQueryConverterUtils.getSchema(clientSchemaManager, tlCustomizationCache, solutionId,
                    tlRedisClient, schemaId, indexSubTypeValues, contextLogger);

            Map<String, IndexDef> indexMap = Objects.requireNonNull(schema.getIndexMap(),
                    "indexMap must not be null"
            );

            String finalESQueryStringQuery =
                    ESQueryConverterUtils.constructESQueryStringQuery(
                            queryStringQueryValue,
                            indexMap,
                            schemaId + ".\\*",
                            new HashSet<>(),
                            contextLogger
                    );

            String[] includeFields =
                    ESQueryConverterUtils.constructESIncludeFields(
                            query.getIncludeFields(),
                            schemaId
                    );

            String vectorQuery = extractVectorQuery(query);

            return new QueryContext(
                    schemaId,
                    indexMap,
                    finalESQueryStringQuery,
                    vectorQuery,
                    includeFields
            );
        }).flatMap(ctx -> {

            String[] parts = ctx.vectorQuery.split(":", 2);

            if (parts.length != 2) {
                return Single.error(
                        new BadRequestException("Invalid vector query format. Expected key:value")
                );
            }

            String fieldName = parts[0];
            String vectorText = parts[1];

            return getEmbeddings(dnpContextRx, vectorText)
                    .map(embeddings -> {

                        String embeddedVectorQuery =
                                fieldName + ":" + embeddings;

                        String finalVectorQuery =
                                constructVectoQuery(
                                        embeddedVectorQuery,
                                        ctx.indexMap,
                                        ctx.schemaId,
                                        contextLogger
                                );

                        return buildQueryObject(
                                query,
                                ctx.schemaId,
                                ctx.finalESQueryStringQuery,
                                finalVectorQuery,
                                ctx.includeFields,
                                contextLogger
                        );
                    });
        }).onErrorResumeNext(e -> {
            if (e instanceof BadRequestException) {
                return Single.error(new BadRequestException(
                        "Error during Semantic Search query translation: "
                                + e.getMessage(), e));
            }
            return Single.error(new InternalServerErrorException(
                    "Unexpected error during Semantic Search query translation: "
                            + e.getMessage(), e));
        });
    }


    private static String constructVectoQuery(String vectorQuery,
                                                      Map<String, IndexDef> indexMap,
                                                      String schemaId,
                                              ContextLogger contextLogger) throws BadRequestException {
        contextLogger.debug("SemanticSearchToOpenSearchQueryConverter.constructVectoQuery vectorQuery (Original): "
                + vectorQuery);

        return buildVectorQuery(vectorQuery, indexMap, schemaId, contextLogger);
    }

    private static String buildVectorQuery(String vectorQuery,
                                                 Map<String, IndexDef> indexMap,
                                                 String schemaId,
                                           ContextLogger contextLogger) throws BadRequestException {
        Pattern pattern = Pattern.compile("([^\\s:()]+):([^\\s]+)");
        Matcher matcher = pattern.matcher(vectorQuery);

        StringBuilder sb = new StringBuilder();
        while (matcher.find()) {
            String fieldName = matcher.group(1);
            String fieldValue = matcher.group(2);

            if (!indexMap.containsKey(fieldName)) {
                throw new BadRequestException("Index field is not found. Index field name: " + fieldName);
            }

            IndexDef indexDef = indexMap.get(fieldName);

            if (indexDef.getIndexMode() != IndexMode.VECTORDB_EMBEDDING) {
                throw new BadRequestException(
                        "Index field '" + fieldName + "' with IndexMode: " + indexDef.getIndexMode()
                                + " is not configured for vector embedding search."
                );
            }

            if (indexDef != null && !indexDef.getFields().isEmpty()) {
                String fieldPath = indexDef.getFields().get(0);

                fieldPath = fieldPath.replaceAll("/\\*/", "/");
                String convertedFieldPath = fieldPath.replaceFirst("^/", "").replace("/", ".");
                convertedFieldPath = convertedFieldPath.replace(":", "\\\\\\:");
                fieldValue =  fieldValue == null ? "" : fieldValue.replace(":", "\\\\:");
                contextLogger.debug("SemanticSearchToOpenSearchQueryConverter. prepareFinalVectorQuery "
                        + "convertedFieldPath:"
                        + convertedFieldPath);
                matcher.appendReplacement(sb, convertedFieldPath + ":" + fieldValue);
            }
        }
        matcher.appendTail(sb);

        String modifiedVectorQuery = sb.toString();
        contextLogger.debug("SemanticSearchToOpenSearchQueryConverter.prepareFinalVectorQuery Vector Query: "
                + modifiedVectorQuery);
        return modifiedVectorQuery;
    }


    private static Single<ArrayNode> getEmbeddings(DnpContextRx dnpContextRx, String vectorQuery)
            throws BadRequestException {
        return EmbeddingUtils.getEmbeddings(dnpContextRx, vectorQuery, null,
                "",
                dnpContextRx.configuration().getValue(REGION, "us-east-1", String.class));
    }


    /**
     * Builds a {@code QueryObject} using the provided query details.
     *
     * @param query                      The query object containing details like maximum results and paging info.
     *                                   Must not be null.
     * @param schemaId                   The schema ID to be used in the query. Must not be null or empty.
     * @param finalQueryStringQueryValue The final query string to be used. May be null.
     * @param finalVectorQuery           The final sorting query string. May be null.
     * @return A {@code QueryObject} built with the specified parameters.
     * @throws IllegalArgumentException if {@code query} or {@code schemaId} is null, or if {@code schemaId} is empty.
     */
    private static QueryObject buildQueryObject(SemanticSearchQuery query, String schemaId,
                                                     String finalQueryStringQueryValue,
                                                     String finalVectorQuery, String[] includeFields,
                                                ContextLogger contextLogger) {
        Objects.requireNonNull(query, "Query parameter must not be null.");
        if (schemaId.trim().isEmpty()) {
            throw new IllegalArgumentException("Schema ID must not be empty.");
        }

        QueryObject.Builder builder = QueryObject.builder(schemaId);

        if (finalQueryStringQueryValue != null) {
            builder.withQueryStringQuery(finalQueryStringQueryValue);
        }

        if (finalVectorQuery != null) {
            builder.withVectorQuery(finalVectorQuery);
        }

        builder.withResultSize(query.getMaximumResults());

        if (includeFields != null
                && includeFields.length != 0) {
            builder.withIncludeFields(includeFields);
        }

        QueryObject queryObject = builder.build();

        contextLogger.debug("Final Query Object: " + JsonObject.mapFrom(queryObject).toString());

        return queryObject;
    }

    private static String extractVectorQuery(SemanticSearchQuery query) throws BadRequestException {
        if (query == null || query.getFtsInfo() == null) {
            throw new BadRequestException(
                    "Invalid query structure. Missing ftsInfo."
            );
        }

        String vectorQuery = query.getFtsInfo().getVectorQuery();

        if (vectorQuery == null || vectorQuery.trim().isEmpty()) {
            throw new BadRequestException(
                    "vectorQuery cannot be null or empty."
            );
        }

        return vectorQuery;
    }

    private static class QueryContext {
        final String schemaId;
        final Map<String, IndexDef> indexMap;
        final String finalESQueryStringQuery;
        final String vectorQuery;
        final String[] includeFields;

        QueryContext(String schemaId,
                     Map<String, IndexDef> indexMap,
                     String finalESQueryStringQuery,
                     String vectorQuery,
                     String[] includeFields) {
            this.schemaId = schemaId;
            this.indexMap = indexMap;
            this.finalESQueryStringQuery = finalESQueryStringQuery;
            this.vectorQuery = vectorQuery;
            this.includeFields = includeFields;
        }
    }
}
