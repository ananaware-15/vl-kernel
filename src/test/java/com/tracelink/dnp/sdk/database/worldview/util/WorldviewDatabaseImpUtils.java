package com.tracelink.dnp.sdk.database.worldview.util;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.database.worldview.model.Dog;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.internal.communication.DataWrapper;
import com.tracelink.wv.common.schema.SchemaManager;
import com.tracelink.wv.common.schema.SchemaRegistryInfo;
import org.apache.commons.lang3.tuple.Pair;
import org.joda.time.DateTime;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Utils to help create worldview test cases.
 */
public class WorldviewDatabaseImpUtils {
    /**
     * Load Dog.getCompoundSchema() and Dog.getNonCompoundSchema()before the tests.
     */
    public static void loadDogSchemas(SchemaManager schemaManager) throws Exception {
        List<String> schemas = Lists.newArrayList(Dog.getNonCompoundSchema(), Dog.getCompoundSchema());
        String dateTimeStr = (new DateTime()).toString();
        List<SchemaRegistryInfo> registryInfoList = schemas.stream().map(SchemaRegistryInfo::parse)
                .map(Try::get).peek((reg) -> {
                    reg.registeredTime = dateTimeStr;
                }).collect(Collectors.toList());
        schemaManager.loadSchema(registryInfoList);
    }

    public static Pair<String, DataWrapper> generateOneRandomDogPair(
            SchemaManager schemaManager) throws Exception {
        String json = Dog.randomDog().toJson();
        DataWrapper dogWrapper = new DataWrapper(json);
        dogWrapper.init(schemaManager);
        return Pair.of(json, dogWrapper);
    }

    public static Pair<List<String>, List<DataWrapper>> generateTwoRandomDogsPair(
            SchemaManager schemaManager) throws Exception {
        List<Dog> dogs = new ArrayList<>();
        Dog dog1 = Dog.randomDog();
        Dog dog2 = Dog.randomDifferentIdDog(dog1);
        dogs.add(dog1);
        dogs.add(dog2);

        List<String> jsons = new ArrayList<>();
        jsons.add(dog1.toJson());
        jsons.add(dog2.toJson());

        List<DataWrapper> dogWrappers = createDataWrapperList(jsons, schemaManager);
        return Pair.of(jsons, dogWrappers);
    }

    public static Pair<String, String> generateOneRandomDogIdPair(
            SchemaManager schemaManager) throws Exception {
        String json = Dog.randomDog().toJson();
        DataWrapper dogWrapper = new DataWrapper(json);
        dogWrapper.init(schemaManager);
        return Pair.of(dogWrapper.getKey(), dogWrapper.getKey());
    }

    public static Pair<List<String>, List<String>> generateTwoRandomDogIdPairs(
            SchemaManager schemaManager) throws Exception {
        Dog dog1 = Dog.randomDog();
        Dog dog2 = Dog.randomDifferentIdDog(dog1);

        List<String> jsons = new ArrayList<>();
        jsons.add(dog1.toJson());
        jsons.add(dog2.toJson());

        List<DataWrapper> dogWrappers = createDataWrapperList(jsons, schemaManager);
        List<String> keys = new ArrayList<>();
        dogWrappers.forEach(dogWrapper -> keys.add(dogWrapper.getKey()));
        return Pair.of(keys, keys);
    }

    public static List<DataWrapper> createDataWrapperList(
            List<String> jsons, SchemaManager schemaManager) throws Exception {
        List<DataWrapper> dataWrapperList = new ArrayList<>();
        for (String json : jsons) {
            DataWrapper dataWrapper = new DataWrapper(json);
            dataWrapper.init(schemaManager);
            dataWrapperList.add(dataWrapper);
        }
        return dataWrapperList;
    }
}
