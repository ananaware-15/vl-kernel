package com.tracelink.dnp.sdk.database.worldview.util;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.database.worldview.model.Dog;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.internal.communication.DataWrapper;
import com.tracelink.wv.utils.common.schema.ServerSchemaManager;
import com.tracelink.wv.utils.common.schema.SchemaRegistryInfo;
import org.apache.commons.lang3.tuple.Pair;
import org.joda.time.DateTime;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Utils to help create worldview test cases.
 */
public class WorldviewDatabaseImpUtils {
    /**
     * Load Dog.getCompoundSchema() and Dog.getNonCompoundSchema()before the tests.
     */
    public static void loadDogSchemas(ServerSchemaManager serverSchemaManager) throws Exception {
        List<String> schemas = Lists.newArrayList(Dog.getNonCompoundSchema(), Dog.getCompoundSchema());
        String dateTimeStr = (new DateTime()).toString();
        List<SchemaRegistryInfo> registryInfoList = schemas.stream().map(SchemaRegistryInfo::parse)
                .map(Try::get).peek((reg) -> {
                    reg.setRegisteredTime(dateTimeStr);
                }).collect(Collectors.toList());
        serverSchemaManager.loadSchema(registryInfoList);
    }

    public static Pair<String, DataWrapper> generateOneRandomDogPair(
            ServerSchemaManager serverSchemaManager) throws Exception {
        String json = Dog.randomDog().toJson();
        DataWrapper dogWrapper = new DataWrapper(json);
        dogWrapper.init(serverSchemaManager);
        return Pair.of(json, dogWrapper);
    }

    public static Pair<List<String>, List<DataWrapper>> generateTwoRandomDogsPair(
            ServerSchemaManager serverSchemaManager) throws Exception {
        List<Dog> dogs = new ArrayList<>();
        Dog dog1 = Dog.randomDog();
        Dog dog2 = Dog.randomDifferentIdDog(dog1);
        dogs.add(dog1);
        dogs.add(dog2);

        List<String> jsons = new ArrayList<>();
        jsons.add(dog1.toJson());
        jsons.add(dog2.toJson());

        List<DataWrapper> dogWrappers = createDataWrapperList(jsons, serverSchemaManager);
        return Pair.of(jsons, dogWrappers);
    }

    public static Pair<String, String> generateOneRandomDogIdPair(
            ServerSchemaManager serverSchemaManager) throws Exception {
        String json = Dog.randomDog().toJson();
        DataWrapper dogWrapper = new DataWrapper(json);
        dogWrapper.init(serverSchemaManager);
        return Pair.of(dogWrapper.getKey(), dogWrapper.getKey());
    }

    public static Pair<List<String>, List<String>> generateTwoRandomDogIdPairs(
            ServerSchemaManager serverSchemaManager) throws Exception {
        Dog dog1 = Dog.randomDog();
        Dog dog2 = Dog.randomDifferentIdDog(dog1);

        List<String> jsons = new ArrayList<>();
        jsons.add(dog1.toJson());
        jsons.add(dog2.toJson());

        List<DataWrapper> dogWrappers = createDataWrapperList(jsons, serverSchemaManager);
        List<String> keys = new ArrayList<>();
        dogWrappers.forEach(dogWrapper -> keys.add(dogWrapper.getKey()));
        return Pair.of(keys, keys);
    }

    public static List<DataWrapper> createDataWrapperList(
            List<String> jsons, ServerSchemaManager serverSchemaManager) throws Exception {
        List<DataWrapper> dataWrapperList = new ArrayList<>();
        for (String json : jsons) {
            DataWrapper dataWrapper = new DataWrapper(json);
            dataWrapper.init(serverSchemaManager);
            dataWrapperList.add(dataWrapper);
        }
        return dataWrapperList;
    }
}
