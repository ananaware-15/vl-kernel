package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.PutMappingRequest;
import org.elasticsearch.common.xcontent.XContentType;

import java.io.File;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Collectors;

public class ElasticsearchUtils {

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
        return loadElasticsearchMapping(restHighLevelClient, vertx, appName, contextLogger, false);
    }

    /**
     * Load Elasticsearch mapping from schema repo or local path into Elasticsearch server
     *
     * @param restHighLevelClient   Elasticsearch Java REST High Level Client
     * @param vertx                 vertx instance
     * @param appName               Application name
     * @param contextLogger         contextLogger
     * @param isTest                to load test mappings or not
     * @return Responses for mapping loading operations {@code List<{@link AcknowledgedResponse}>}
     */
    public static List<AcknowledgedResponse> loadElasticsearchMapping(RestHighLevelClient restHighLevelClient,
                                                                      Vertx vertx,
                                                                      String appName,
                                                                      ContextLogger contextLogger,
                                                                      boolean isTest) {
        return getElasticsearchMapping(vertx, appName, contextLogger, isTest).stream()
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
     * @param isTest            to load test mappings or not
     * @return List of elasticsearch mapping files content
     */
    public static List<String> getElasticsearchMapping(Vertx vertx, String appName, ContextLogger contextLogger,
                                                       boolean isTest) {
        List<String> esMapping = SchemasRepo.getInstance(vertx, contextLogger)
                .getESMappingsForApp(appName);

        // disable indexing fields not yet specified in the mapping
        esMapping.add("{\"dynamic\": \"strict\"}");

        if (isTest) {
            esMapping.addAll(getTestElasticsearchMapping(contextLogger));
        }
        return esMapping;
    }

    private static List<String> getTestElasticsearchMapping(ContextLogger contextLogger) {
        String filePath = "/elasticsearch/mappings";

        return loadFilesInDirectory(filePath, contextLogger)
                .map(pairList -> pairList
                        .stream()
                        .map(Pair::getRight)
                        .collect(Collectors.toList())
                ).getOrElseGet(ex -> {
                    contextLogger.error("Exception thrown when loading Elasticsearch mapping", ex);
                    throw new ElasticsearchInitializationException("Cannot initialize Elasticsearch mappings");
                });
    }

    private static AcknowledgedResponse makeMappingRequest(ESIndexTypeEnum type,
                                                           String mapping,
                                                           RestHighLevelClient restHighLevelClient,
                                                           ContextLogger contextLogger) {
        return Try.of(() -> {
            PutMappingRequest request = new PutMappingRequest(BaseElasticsearchClient.getIndexByType(type));
            request.source(mapping, XContentType.JSON);
            return restHighLevelClient.indices().putMapping(request, RequestOptions.DEFAULT);
        }).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when writing Elasticsearch mapping " + mapping, ex);
            throw new ElasticsearchInitializationException("Cannot initialize Elasticsearch mappings");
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
}
