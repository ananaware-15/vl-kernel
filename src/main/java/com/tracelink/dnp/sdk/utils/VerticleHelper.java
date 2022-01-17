package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleSeedData;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;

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
