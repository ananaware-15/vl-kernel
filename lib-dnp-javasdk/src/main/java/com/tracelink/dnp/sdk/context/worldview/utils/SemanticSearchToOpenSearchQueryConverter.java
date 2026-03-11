
package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.JsonNode;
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
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static software.amazon.awssdk.profiles.ProfileProperty.REGION;

public class SemanticSearchToOpenSearchQueryConverter {

    protected static final Set<String> NUMERIC_TYPES = Set.of(
            "long", "integer", "short", "double", "float"
    );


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
        AtomicReference<Schema> schema = new AtomicReference<>();

        return Single.fromCallable(() -> {
            ESQueryConverterUtils.validate(clientSchemaManager, tlCustomizationCache, solutionId, tlRedisClient);
            contextLogger.debug("SemanticSearchToOpenSearchQueryConverter.convertToQueryObject query : {}", query);

            String schemaId = Optional.ofNullable(query.getSchemaId())
                    .filter(id -> !id.isEmpty())
                    .orElseThrow(() -> new BadRequestException("Schema ID cannot be null or empty."));

            if (query.getRetrieval().getRetrievalK() <= 0) {
                throw new BadRequestException("RetrievalK must be greater than 0.");
            }

            String queryStringQueryValue = query.getRetrieval().getFilter();

            List<String> indexSubTypeValues = new ArrayList<>();
            // Identify subType value from the Query
            if (queryStringQueryValue != null && !queryStringQueryValue.isEmpty()) {
                indexSubTypeValues = ESQueryConverterUtils
                        .identifySubTypeValuesFromQuery(queryStringQueryValue);
            }

            schema.set(ESQueryConverterUtils.getSchema(clientSchemaManager, tlCustomizationCache, solutionId,
                    tlRedisClient, schemaId, indexSubTypeValues, contextLogger));

            Map<String, IndexDef> indexMap = Objects.requireNonNull(schema.get().getIndexMap(),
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

            String vectorQuery = extractVectorQuery(query);

            SemanticSearchQuery.Rerank rerank = query.getRerank();

            if (rerank != null && rerank.getQuery() != null && !rerank.getQuery().isEmpty()) {

                if (rerank.getRerankK() < 0) {
                    throw new BadRequestException("RerankK can't be negative");
                }

                if (rerank.getRerankK() > query.getRetrieval().getRetrievalK()) {
                    throw new BadRequestException("RerankK must be less than or equal to retrieval K");
                }

                if (rerank.getRerankK() == 0) {
                    throw new BadRequestException("RerankK is mandatory and must be a non-zero positive integer");
                }

            }

            String[] includeFields =
                    ESQueryConverterUtils.constructESIncludeFields(
                            query.getIncludeFields(),
                            schemaId
                    );

            return new QueryContext(
                    schemaId,
                    indexMap,
                    finalESQueryStringQuery,
                    vectorQuery,
                    rerank,
                    includeFields
            );
        }).flatMap(ctx -> {

            String[] parts = ctx.vectorQuery.split(":", 2);

            if (parts.length != 2) {
                return Single.error(
                        new BadRequestException("Invalid vector query format. Expected indexName:value")
                );
            }

            String indexName = parts[0];
            String vectorText = parts[1];

            return getEmbeddings(dnpContextRx, vectorText)
                    .map(embeddings -> {
                        String embeddedVectorQuery = indexName + ":" + embeddings;
                        return constructVectorQuery(
                                embeddedVectorQuery,
                                ctx.indexMap,
                                ctx.schemaId,
                                contextLogger
                        );
                    })
                    .map(finalVectorQuery -> {
                        String rerankQuery = ctx.rerank != null ? ctx.rerank.getQuery() : "";

                        if (rerankQuery != null && !rerankQuery.isEmpty()) {
                            String[] rerankParts = ctx.rerank.getQuery().split(":", 2);

                            if (rerankParts.length != 2) {
                                throw new BadRequestException("Invalid rerank query format. Expected indexName:value");
                            }

                            String finalRerankQuery = constructRerankQuery(
                                    rerankQuery,
                                    ctx.indexMap,
                                    ctx.schemaId,
                                    contextLogger,
                                    schema.get()
                            );
                            ctx.rerank.setQuery(finalRerankQuery);
                        }

                        return buildQueryObject(
                                query,
                                ctx.schemaId,
                                ctx.finalESQueryStringQuery,
                                finalVectorQuery,
                                ctx.includeFields,
                                ctx.rerank,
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


    private static String constructVectorQuery(String vectorQuery,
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

    private static String constructRerankQuery(String rerankQuery,
                                               Map<String, IndexDef> indexMap,
                                               String schemaId,
                                               ContextLogger contextLogger,
                                               Schema schema) throws BadRequestException {
        contextLogger.debug("SemanticSearchToOpenSearchQueryConverter.constructRerankQuery rerankQuery (Original): "
                + rerankQuery);

        return buildRerankQuery(rerankQuery, indexMap, schemaId, contextLogger, schema);
    }

    private static String buildRerankQuery(String rerankQuery,
                                           Map<String, IndexDef> indexMap,
                                           String schemaId,
                                           ContextLogger contextLogger,
                                           Schema schema) throws BadRequestException {
        Pattern pattern = Pattern.compile("([^\\s:()]+):([^\\s]+)");
        Matcher matcher = pattern.matcher(rerankQuery);

        StringBuilder sb = new StringBuilder();
        while (matcher.find()) {
            String fieldName = matcher.group(1);
            String fieldValue = matcher.group(2);

            if (!indexMap.containsKey(fieldName)) {
                throw new BadRequestException("Index field mentioned in rerank "
                        + "query is not found. Index field name: " + fieldName);
            }

            IndexDef indexDef = indexMap.get(fieldName);

            if (!indexDef.getIndexMode().toString().contains("VECTORDB_")) {
                throw new BadRequestException(
                        "Rerank Index field '" + fieldName
                                + "' with IndexMode: " + indexDef.getIndexMode()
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


                String actualFieldName = fieldPath.split("/")[fieldPath.split("/").length - 1];
                JsonNode dataNode = schema.getDataNode();
                if (dataNode != null) {
                    contextLogger.info("SemanticSearchToOpenSearchQueryConverter. prepareFinalVectorQuery "
                            + "dataNode: {}", dataNode);
                    JsonNode actualFieldNode = dataNode.findValue(actualFieldName);
                    contextLogger.info("SemanticSearchToOpenSearchQueryConverter. prepareFinalVectorQuery "
                            + "actualFieldNode: {}", actualFieldNode);
                    if (actualFieldNode != null) {
                        JsonNode esTypeNode = actualFieldNode.get("es_type");
                        contextLogger.info("SemanticSearchToOpenSearchQueryConverter. prepareFinalVectorQuery "
                                + "esTypeNode: {}", esTypeNode);
                        if (esTypeNode != null) {
                            String esType = esTypeNode.asText();
                            if (NUMERIC_TYPES.contains(esType)) {
                                throw new BadRequestException("Rerank query cannot be a numeric field type: " + esType);
                            } else {
                                contextLogger.info("SemanticSearchToOpenSearchQueryConverter. "
                                                + "prepareFinalVectorQuery rerankQuery field is not a numeric field "
                                                + "type: {}", esType);
                            }
                        }
                    }
                }
            }
        }
        matcher.appendTail(sb);

        String modifiedRerankQuery = sb.toString();
        contextLogger.debug("SemanticSearchToOpenSearchQueryConverter.prepareFinalRerankQuery Rerank Query: "
                + modifiedRerankQuery);
        return modifiedRerankQuery;
    }


    public static Single<ArrayNode> getEmbeddings(DnpContextRx dnpContextRx, String rawText)
            throws BadRequestException {
        return EmbeddingUtils.getEmbeddings(dnpContextRx, rawText, null,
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
                                                SemanticSearchQuery.Rerank rerank, ContextLogger contextLogger) {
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

        if (rerank != null) {
            builder.withRerank(rerank);
        }

        builder.withResultSize(query.getRetrieval().getRetrievalK());

        QueryObject queryObject = builder.build();

        contextLogger.debug("Final Query Object: " + JsonObject.mapFrom(queryObject).toString());

        return queryObject;
    }

    private static String extractVectorQuery(SemanticSearchQuery query) throws BadRequestException {
        if (query == null || query.getRetrieval() == null) {
            throw new BadRequestException(
                    "Invalid query structure. Missing ftsInfo."
            );
        }

        String vectorQuery = query.getRetrieval().getVectorQuery();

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
        final SemanticSearchQuery.Rerank rerank;

        QueryContext(String schemaId,
                     Map<String, IndexDef> indexMap,
                     String finalESQueryStringQuery,
                     String vectorQuery,
                     SemanticSearchQuery.Rerank rerank,
                     String[] includeFields) {
            this.schemaId = schemaId;
            this.indexMap = indexMap;
            this.finalESQueryStringQuery = finalESQueryStringQuery;
            this.vectorQuery = vectorQuery;
            this.includeFields = includeFields;
            this.rerank = rerank;
        }
    }
}
