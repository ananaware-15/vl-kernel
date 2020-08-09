package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.AWSClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.api.database.context.ReadContext;
import com.tracelink.dnp.api.database.context.WriteContext;
import com.tracelink.dnp.api.database.request.WriteOptions;
import com.tracelink.dnp.api.database.result.ReadResult;
import com.tracelink.dnp.api.database.result.ReadResultEntry;
import com.tracelink.dnp.sdk.awsclient.TLAwsRegistry;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleSeedData;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.database.worldview.WorldviewDatabaseImpl;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static java.lang.String.format;

public class VerticleHelper {
    private final ContextLogger defaultLogger;
    private final Vertx vertx;
    private final InitialSettings initialSettings;

    /**
     * @param defaultLogger   the logger
     * @param vertx           the vertex
     * @param initialSettings the initialSettings
     */
    public VerticleHelper(ContextLogger defaultLogger, Vertx vertx, InitialSettings initialSettings) {
        this.defaultLogger = defaultLogger;
        this.vertx = vertx;
        this.initialSettings = initialSettings;
    }


    /**
     * @param appName the application name
     * @return an instance of the database
     */
    public Maybe<Database> getDatabase(String appName) {
        String dataSpace = initialSettings.getInitialInternalDataSpace();
        if (StringUtils.isAnyEmpty(appName, dataSpace)) {
            defaultLogger.error("appName or dataspace cannot be empty. appName {}, dataspace {}", appName, dataSpace);
            return Maybe.just(WorldviewDatabaseImpl.builder()
                    .withVertx(vertx)
                    .withLogger(defaultLogger)
                    .withAppName(appName)
                    .build());
        } else {
            String dbName = String.format("%s-%s-db", appName, dataSpace);
            DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                    .setAppName(appName)
                    .setDbName(dbName)
                    .setDataspace(dataSpace)
                    .build();
            return WorldviewClientsCache.getInstance()
                    .getClient(vertx, dbConfig)
                    .onErrorReturn(error -> {
                        defaultLogger.error(format("failed to get wv client for %s", dbName), error);
                        return WorldviewDatabaseImpl.builder()
                                .withVertx(vertx)
                                .withLogger(defaultLogger)
                                .withAppName(appName)
                                .build();
                    });
        }
    }

    /**
     * Save seed data to WV
     *
     * @param moduleSeedData ModuleSeedData
     * @return Completable
     */
    private Completable saveModuleSaveDataToWv(ModuleSeedData moduleSeedData) {
        return ApplicationContext.getAppName()
                .toSingle()
                .flatMapMaybe(this::getDatabase)
                .flatMapCompletable(wvclient -> {
                    // If have seed data to load, make that wv client
                    // can be accessible from Application Module to use the seed dat
                    return getValidDataEntryFromSeedData(moduleSeedData)
                            .flatMapCompletable(dataEntries -> {
                                WriteContext writeContext = WriteContext.builder().build();
                                // Batch write to WV and skip the version check for loading the seed data
                                return saveRecordsToWv(wvclient, dataEntries, writeContext);
                            });
                });
    }

    /**
     * Save records to WV
     *
     * @param wvclient     wv client
     * @param dataEntries  data to be written
     * @param writeContext context
     * @return Completable
     */
    private Completable saveRecordsToWv(Database wvclient, List<String> dataEntries,
                                        WriteContext writeContext) {
        WriteOptions options = new WriteOptions();
        options.setSkipVerChk(true);

        return getExistingRecords(wvclient, dataEntries)
                .map(existingIds -> dataEntries.stream()
                        .filter(entry -> shouldWriteSeed(existingIds, entry, defaultLogger))
                        .collect(Collectors.toList()))
                .doOnSuccess(seedData -> defaultLogger.info(format("Saving %d entries to WV", seedData.size())))
                .filter(seedData -> seedData.size() > 0)
                .map(seedData -> wvclient.createWriteBatch().create(seedData, options))
                .filter(Try::isSuccess)
                .map(Try::get)
                .flatMap(batch -> Maybe.fromSingle((wvclient.batchWrite(batch, writeContext))))
                .map(writeResult -> {
                    if (writeResult.isSuccess()) {
                        defaultLogger.info("Successfully batch write seed data records to wv");
                    } else {
                        String errMsg = "Fail to save seed data records to WV";
                        defaultLogger.error(errMsg, writeResult.getCause());
                    }
                    return "";
                })
                .ignoreElement();
    }

    private Maybe<List<String>> getExistingRecords(Database wvclient, List<String> dataEntries) {
        var seedIds = dataEntries.stream()
                .map(entry -> Json.decodeValue(entry, Map.class))
                .filter(Try::isSuccess)
                .map(Try::get)
                .map(this::getPrimaryKey)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        return wvclient.getMany(seedIds, ReadContext.builder().setKeyOnly(true).build())
                .filter(Try::isSuccess)
                .map(Try::get)
                .map(ReadResult::documents)
                .map(docs -> docs.stream()
                        .map(ReadResultEntry::primaryKey)
                        .filter(Optional::isPresent)
                        .map(Optional::get)
                        .map(pk -> pk.split("#")[1])
                        .collect(Collectors.toList())
                );
    }

    /**
     * Method to fetch records to be written to wv from seed data
     *
     * @param moduleSeedData ModuleSeedData
     * @return Single of List of string
     */
    private static Single<List<String>> getValidDataEntryFromSeedData(ModuleSeedData moduleSeedData) {
        return Single.just(moduleSeedData)
                .onErrorResumeNext(ign -> Single.error(new NullPointerException("Found null Seed Data")))
                .flatMap(moduleSeedD -> Observable.fromIterable(moduleSeedD.getSeedData())
                        .map(ModuleSeedData.SeedDataEntry::getData)
                        .filter(StringUtils::isNotEmpty)
                        .map(rawRecord -> rawRecord.replace("\\", ""))
                        .toList());
    }

    private static boolean shouldWriteSeed(List<String> ids, String json, ContextLogger logger) {
        var entry = Json.decodeValue(json, Map.class).orElse(Maps.newHashMap());
        var id = (String) entry.getOrDefault("id", null);
        if (id != null && ids.contains(id)) {
            logger.info(format("Seed record [%s] exists in database, Skipping...", id));
            return false;
        }

        return true;
    }

    private String getPrimaryKey(Map<String, Object> entry) {
        var id = (String) entry.getOrDefault("id", null);
        var schemaId = (String) entry.getOrDefault("schemaId", null);
        if (id != null && schemaId != null) {
            return String.format("%s#%s", schemaId, id);
        }

        return null;
    }
}
