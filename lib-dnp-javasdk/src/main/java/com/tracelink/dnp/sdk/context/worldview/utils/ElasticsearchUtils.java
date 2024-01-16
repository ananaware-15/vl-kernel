package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.util.DbUtils;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.GetIndexTemplatesRequest;
import org.elasticsearch.client.indices.GetIndexTemplatesResponse;
import org.elasticsearch.client.indices.GetMappingsRequest;
import org.elasticsearch.client.indices.IndexTemplatesExistRequest;
import org.elasticsearch.client.indices.PutIndexTemplateRequest;
import org.elasticsearch.client.indices.PutMappingRequest;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.common.xcontent.XContentFactory;
import org.elasticsearch.common.xcontent.XContentType;

import java.io.File;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Collectors;

public class ElasticsearchUtils {
    private static ConcurrentHashMap<String, Boolean> schemaVsSubTypeExistenceMap = new ConcurrentHashMap();

    /**
     * Load Elasticsearch mapping from schema repo or local path into Elasticsearch server
     *
     * @param restHighLevelClient   Elasticsearch Java REST High Level Client
     * @param vertx                 vertx instance
     * @param appName               Application name
     * @param contextLogger         contextLogger
     * @return Responses for mapping loading operations {@code List<{@link AcknowledgedResponse}>}
     */
    public static List<AcknowledgedResponse> loadElasticsearchMapping(RestHighLevelClient restHighLevelClient,
                                                                      Vertx vertx,
                                                                      String appName,
                                                                      ContextLogger contextLogger) {
        return getElasticsearchMapping(vertx, appName, contextLogger).stream()
                .flatMap(mapping ->
                        Arrays.stream(ESIndexTypeEnum.values()).distinct()
                                .map(type -> makeMappingRequest(type, mapping, restHighLevelClient, contextLogger)))
                .collect(Collectors.toList());

    }

    /**
     * Get Elasticsearch mappings from both SchemaRepo and elasticsearch/mappings if exists
     *
     * @param vertx             Vertx instance
     * @param appName           Application name
     * @param contextLogger     contextLogger
     * @return List of elasticsearch mapping files content
     */
    public static List<String> getElasticsearchMapping(Vertx vertx, String appName, ContextLogger contextLogger) {
        List<String> esMapping = SchemasRepo.getInstance(vertx, contextLogger)
                .getESMappingsForApp(appName);

        // disable indexing fields not yet specified in the mapping
        esMapping.add("{\"dynamic\": \"strict\"}");
        return esMapping;
    }

    /**
     * Retrieves the Elasticsearch mapping stored field set for a given schema Id and application name.
     *
     * @param schemaId      the schema ID
     * @param appName       the application name associated with the mapping
     * @param contextLogger the logger to be used for logging
     * @return a {@code Maybe} object representing the stored field set for the mapping, or an empty
     */
    public static Maybe<Set<String>> getESMappingStoredFieldSet(String schemaId, String appName,
                                                                ContextLogger contextLogger) {
        return ElasticsearchMappingCache.getStoredFieldSet(schemaId, appName, contextLogger);
    }

    private static AcknowledgedResponse makeMappingRequest(ESIndexTypeEnum type,
                                                           String mapping,
                                                           RestHighLevelClient restHighLevelClient,
                                                           ContextLogger contextLogger) {
        return Try.of(() -> {
            PutMappingRequest request = new PutMappingRequest(BaseElasticsearchClient
                    .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
            request.source(mapping, XContentType.JSON);
            var response = restHighLevelClient.indices().putMapping(request, RequestOptions.DEFAULT);

            GetMappingsRequest getMappingsRequest = new GetMappingsRequest()
                    .indices(BaseElasticsearchClient
                            .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
            var getMappingsResponse = restHighLevelClient.indices()
                    .getMapping(getMappingsRequest, RequestOptions.DEFAULT);
            var mappingMetadata = getMappingsResponse.mappings().values().stream().findFirst().get();
            var mappingFromServer = mappingMetadata.getSourceAsMap();

            var indexTemplate = BaseElasticsearchClient.getIndexByType(type) + "_template";
            IndexTemplatesExistRequest indexTemplatesExistRequest =
                    new IndexTemplatesExistRequest(indexTemplate);
            boolean indexTemplateExists = restHighLevelClient.indices().existsTemplate(indexTemplatesExistRequest,
                    RequestOptions.DEFAULT);

            if (indexTemplateExists) {
                GetIndexTemplatesRequest getIndexTemplatesRequest = new GetIndexTemplatesRequest(indexTemplate);
                GetIndexTemplatesResponse getTemplatesResponse = restHighLevelClient
                        .indices()
                        .getIndexTemplate(getIndexTemplatesRequest, RequestOptions.DEFAULT);

                if (getTemplatesResponse.getIndexTemplates().size() == 1) {
                    var templateFromServer = getTemplatesResponse.getIndexTemplates().get(0);
                    var aliasesFromServer = templateFromServer.aliases()
                            .get(BaseElasticsearchClient
                                    .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.READ))
                            .toXContent(XContentFactory.jsonBuilder().startObject(), AliasMetadata.EMPTY_PARAMS)
                            .endObject();

                    PutIndexTemplateRequest putIndexTemplateRequest = new PutIndexTemplateRequest(indexTemplate);
                    putIndexTemplateRequest.settings(templateFromServer.settings());
                    putIndexTemplateRequest.patterns(templateFromServer.patterns());
                    putIndexTemplateRequest.aliases(aliasesFromServer);
                    putIndexTemplateRequest.mapping(mappingFromServer);
                    response = restHighLevelClient
                            .indices()
                            .putTemplate(putIndexTemplateRequest, RequestOptions.DEFAULT);

                }
            }
            return response;
        }).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when writing Elasticsearch mapping " + mapping, ex);
            throw new ElasticsearchInitializationException("Cannot initialize Elasticsearch mappings", ex);
        });
    }

    /**
     * Load files from a directory into a list of Pair of Strings. Left is the file name and Right is the file content
     *
     * @param directoryPath Path to the directory
     * @param contextLogger contextLogger
     * @return {@code Try<List<Pair<String, String>>>}
     */
    public static Try<List<Pair<String, String>>> loadFilesInDirectory(String directoryPath,
                                                                       ContextLogger contextLogger) {
        return Try.of(() -> {
            File jarFile = new File(ElasticsearchUtils.class
                    .getProtectionDomain()
                    .getCodeSource()
                    .getLocation()
                    .getPath());

            List<String> fileNames = new ArrayList<>();
            if (jarFile.isFile()) {  // Run with JAR file
                JarFile jar = new JarFile(jarFile);
                Enumeration<JarEntry> entries = jar.entries(); //gives ALL entries in jar
                while (entries.hasMoreElements()) {
                    String name = entries.nextElement().getName();
                    if (name.startsWith(directoryPath.replaceAll("^/+", "") + "/")
                            && name.endsWith(".json")) { //filter according to the path
                        fileNames.add(name.substring(name.lastIndexOf("/") + 1));
                    }
                }
                jar.close();
            } else {
                try (InputStream resourceStream = ElasticsearchUtils.class
                        .getResourceAsStream(directoryPath)) {
                    fileNames = IOUtils.readLines(resourceStream, Charset.defaultCharset());
                }
            }

            return fileNames
                    .stream()
                    .map(fileName ->
                            Try.of(() -> {
                                String fileContent = IOUtils.toString(
                                        ElasticsearchUtils.class
                                                .getResourceAsStream(directoryPath + "/" + fileName),
                                        Charset.defaultCharset());
                                return Pair.of(fileName, fileContent);
                            }).getOrElseGet(ex -> {
                                contextLogger.error("Exception thrown when loading file "
                                        + fileName, ex);
                                throw new ElasticsearchInitializationException(
                                        "Cannot load Elasticsearch schemas or mappings");
                            })
                    )
                    .collect(Collectors.toList());
        });
    }

    /**
     * Validates the subType field against ES schema
     * @param payload request payload
     * @param contextLogger logger
     * @param schemaValidator schemaValidator
     * @return {@link Completable}
     * @throws Exception BadRequestException
     */
    public static Completable validateSubtypeFieldAgainstESSchema(String payload,
                                                                  ContextLogger contextLogger,
                                                                  SchemaValidator schemaValidator) throws Exception {
        contextLogger.debug("SubType checking" + Thread.currentThread().getName());
        String requestedSubtype = extractSubType(payload);
        String requestedSchemaId = extractSchemaId(payload);
        Integer requestSchemaVersion = extractSchemaVersion(payload);
        String primaryKey = DbUtils.generatePrimaryKey(requestedSchemaId, String.valueOf(requestSchemaVersion));
        if (schemaVsSubTypeExistenceMap.containsKey(primaryKey) && schemaVsSubTypeExistenceMap.get(primaryKey)) {
            return Completable.complete();
        } else {
            if (requestedSubtype != null && !requestedSubtype.isBlank()) {
                Schema schema = schemaValidator.getSchema(requestedSchemaId, requestSchemaVersion);
                JsonObject schemaJson = JsonObject.fromJson(schema.getSchemaContent()).get();
                schemaJson = schemaJson.getJsonObject("properties");
                if (schemaJson.containsKey("subType")) {
                    contextLogger.debug("SubType exists for schema {}. Its value has been cached", primaryKey);
                    schemaVsSubTypeExistenceMap.put(primaryKey, true);
                    return Completable.complete();
                } else {
                    String errorMsg = "Error: schema doesn't support subType. Primary Key: " + primaryKey;
                    contextLogger.error("Error: schema doesn't support subType. Primary Key: {}", primaryKey);
                    throw new BadRequestException(errorMsg);
                }
            }
            return Completable.complete();
        }
    }

    /**
     * extract subType value from ES payload
     * @param payload ES payload
     * @return subType field value
     */
    public static String extractSubType(String payload) {
        JsonObject payloadJson = JsonObject.fromJson(payload).get();
        return payloadJson.getString("subType");
    }

    /**
     * extract schemaId value from ES payload
     * @param payload ES payload
     * @return schemaId field value
     */
    public static String extractSchemaId(String payload) {
        JsonObject payloadJson = JsonObject.fromJson(payload).get();
        return payloadJson.getString("schemaId");
    }

    /**
     * extract schemaVersion value from ES payload
     * @param payload ES payload
     * @return schemaVersion field value
     */
    public static Integer extractSchemaVersion(String payload) {
        JsonObject payloadJson = JsonObject.fromJson(payload).get();
        return payloadJson.getInteger("schemaVersion");
    }

}
