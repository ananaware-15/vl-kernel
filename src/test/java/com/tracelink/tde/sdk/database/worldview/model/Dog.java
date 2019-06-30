package com.tracelink.tde.sdk.database.worldview.model;

import com.google.common.base.MoreObjects;
import com.tracelink.wv.common.util.Guid;
import org.apache.commons.lang3.RandomStringUtils;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Random;
import java.util.Set;

import static com.tracelink.wv.common.util.DbUtils.generatePrimaryKey;

/**
 * Represents a dog license for testing
 */
public class Dog implements Payload {

    public transient static final String SCHEMA_ID = "dog.json";
    public transient static final int SCHEMA_VERSION = 1;
    public transient static final int DATA_VERSION = 0;
    public transient static final String OBJECT_TYPE_DATA = "data";

    // Not required fields
    public String id;

    // Required fields
    public int dataVersion = DATA_VERSION;
    public String schemaId = SCHEMA_ID;
    public String objectType = OBJECT_TYPE_DATA;
    public int schemaVersion = SCHEMA_VERSION;

    @IndexAttribute()
    public String dogName;

    @IndexAttribute()
    public String ownerName;
    public Address address;
    public final Instant licenseIssued = Instant.now();
    public final boolean goodDog = true;
    public String gender;

    // TODO: handle local date index
    // @IndexAttribute()
    public transient LocalDate birthDate;

    @IndexAttribute()
    public int weight;

    @IndexAttribute()
    public String breed;

    @IndexAttribute
    public Set<String> hobbies;

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Dog)) return false;
        Dog dog = (Dog) o;
        return goodDog == dog.goodDog &&
                weight == dog.weight &&
                Objects.equals(dogName, dog.dogName) &&
                Objects.equals(ownerName, dog.ownerName) &&
                Objects.equals(address, dog.address) &&
                Objects.equals(licenseIssued, dog.licenseIssued) &&
                Objects.equals(gender, dog.gender) &&
                Objects.equals(birthDate, dog.birthDate) &&
                Objects.equals(breed, dog.breed) &&
                Objects.equals(hobbies, dog.hobbies) &&
                Arrays.equals(dogKey, dog.dogKey);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(dogName, ownerName, address, licenseIssued, goodDog, gender, birthDate, weight, breed, hobbies);
        result = 31 * result + Arrays.hashCode(dogKey);
        return result;
    }

    @Override
    public String toString() {
        return MoreObjects.toStringHelper(this)
                .add("dogName", dogName)
                .add("ownerName", ownerName)
                .add("address", address)
                .add("licenseIssued", licenseIssued)
                .add("goodDog", goodDog)
                .add("gender", gender)
                .add("birthDate", birthDate)
                .add("weight", weight)
                .add("breed", breed)
                .add("hobbies", hobbies)
                .toString();
    }

    public static Dog randomDog() {
        Dog dog = new Dog();

        dog.id = Guid.type1();
        dog.dataVersion = 0;
        dog.dogName = randomDogName();
        dog.ownerName = randomPersonName();
        dog.breed = randomBreed();
        dog.gender = randomGender();
        dog.weight = randomWeight();
        dog.birthDate = randomDate();
        dog.address = Address.address();
        dog.hobbies = randomHobbies();
        return dog;
    }

    public static Dog randomDogWithHobbies() {
        Dog dog = randomDog();
        dog.hobbies = randomNonEmptyHobbies();
        return dog;
    }

    public static Dog randomDifferentIdDog(Dog otherDog) {
        String otherDogId = otherDog.id;
        String newId = Guid.type1();
        while (newId.equals(otherDogId)) {
            newId = Guid.type1();
        }
        Dog dog = Dog.randomDog();
        dog.id = newId;
        return dog;
    }

    private static LocalDate randomDate() {
        Instant instant = Instant.ofEpochSecond(getRandomTimeBetweenTwoDates());
        LocalDateTime randomDateTime = LocalDateTime.ofInstant(instant, ZoneId.of("UTC-06:00"));
        return randomDateTime.toLocalDate();
    }

    private static int randomWeight() {
        return 40 + new Random().nextInt(20);
    }

    private static String randomGender() {
        return GENDER[new Random().nextInt(GENDER.length)];
    }

    private static String randomDogName() {
        return DOG_NAMES[new Random().nextInt(DOG_NAMES.length)];
    }

    private static String randomBreed() {
        return BREEDS[new Random().nextInt(BREEDS.length)];
    }

    private static Set<String> randomHobbies() {
        Set<String> hobbies = new HashSet<>();
        int count = (int) (Math.random()*4);
        while (hobbies.size() < count) {
            String hobby = HOBBIES[new Random().nextInt(HOBBIES.length)];
            if (!hobbies.contains(hobby)) {
                hobbies.add(hobby);
            }
        }
        return hobbies;
    }

    private static Set<String> randomNonEmptyHobbies() {
        Set<String> hobbies = new HashSet<>();
        int count = (int) new Random().nextInt(HOBBIES.length) + 1;
        while (hobbies.size() < count) {
            String hobby = HOBBIES[new Random().nextInt(HOBBIES.length)];
            if (!hobbies.contains(hobby)) {
                hobbies.add(hobby);
            }
        }
        return hobbies;
    }

    private static final String[] BREEDS =
            {"Dogue de Bordeaux",
                    "St. Bernard",
                    "Labrador",
                    "Irish Setter",
                    "Dalmatian",
                    "Golden Retriever",
                    "Mixed",
                    "Chesapeake Bay Retriever",
                    "Newfoundland",
                    "Pug",
                    "Poodle",
                    "Chihuahua"};

    private static final String[] DOG_NAMES =
            {"Spot",
                    "King",
                    "Sounder",
                    "Hounder",
                    "Yeller",
                    "Lassie",
                    "Joe"};

    private static final String[] OWNERS =
            {"Adam",
                    "Bob",
                    "Carl",
                    "Debbie",
                    "Edward",
                    "Felicia",
                    "Gwen",
                    "Harry",
                    "Ian",
                    "Jack",
                    "Kevin",
                    "Larry"};

    private static final String[] GENDER = {"Male", "Female"};

    private static final String[] HOBBIES =
            {
                    "Swimming",
                    "Hiking",
                    "Sleeping",
                    "Eating",
                    "Ball Game"
            };

    private static String randomString() {
        int length = 6;
        String init = RandomStringUtils.randomAlphabetic(1).toUpperCase();
        return init + RandomStringUtils.randomAlphabetic(length).toLowerCase();
    }

    private static String randomPersonName() {
        return OWNERS[new Random().nextInt(OWNERS.length)];
    }

    private static final Instant end = Instant.now();
    private static final long endTime = end.toEpochMilli() / 1000;
    private static final Instant begin = end.minus(10 * 365, ChronoUnit.DAYS);
    private static final long beginTime = begin.toEpochMilli() / 1000;

    private static long getRandomTimeBetweenTwoDates() {
        long diff = endTime - beginTime + 1;
        return beginTime + (long) (Math.random() * diff);
    }

    //below is needed in case update operation is needed
    //without this, wv server will generate a new key automatically
    //and could cause unwanted effect, like assigning a new key at
    //update call when caller does not reuse the Doc object returned
    //from prior get method.
    @Override
    public byte[] key() {
        if (dogKey == null) {
            if (id == null) {
                id = Guid.type1();
            }
            dogKey = generatePrimaryKey(SCHEMA_ID, id).getBytes();
        }
        return dogKey;
    }

    public byte[] dogKey;

    public static String getNonCompoundSchema() {
        return "{\n" +
                "  \"$schema\": \"http://json-schema.org/draft-04/schema#\",\n" +
                "  \"title\": \"tdeapp:project:v1\",\n" +
                "  \"type\": \"object\",\n" +
                "  \"schemaId\": \"schema-of-schema\",\n" +
                "  \"schemaVersion\": 1,\n" +
                "  \"objectType\": \"" + SCHEMA_ID + "\",\n" +
                "  \"dataVersion\": " + SCHEMA_VERSION + ",\n" +
                "  \"javaInterfaces\": [\n" +
                "    \"com.tracelink.tde.api.TLObject\",\n" +
                "    \"com.tracelink.tde.api.TLPersistence\"\n" +
                "  ],\n" +
                "  \"properties\": {\n" +
                "    \"id\": {\n" +
                "      \"type\": \"string\",\n" +
                "      \"description\": \"Optional id of the project\",\n" +
                "      \"example\": \"8f996821-fd3f-402a-b3cd-8c5cd32f4e1d\"\n" +
                "    },\n" +
                "    \"dataVersion\": {\n" +
                "      \"type\": \"integer\",\n" +
                "      \"description\": \"dataVersion of the data\",\n" +
                "      \"example\": \"1\"\n" +
                "    },\n" +
                "    \"schemaId\": {\n" +
                "      \"type\": \"string\",\n" +
                "      \"description\": \"the schema type\",\n" +
                "      \"example\": \"8f996821-fd3f-402a-b3cd-8c5cd32f4e1d\"\n" +
                "    },\n" +
                "    \"schemaVersion\": {\n" +
                "      \"type\": \"number\"\n" +
                "    },\n" +
                "    \"dogName\": {\n" +
                "      \"type\": \"string\"\n" +
                "    },\n" +
                "    \"ownerName\": {\n" +
                "      \"type\": \"string\"\n" +
                "    },\n" +
                "    \"weight\": {\n" +
                "      \"type\": \"number\"\n" +
                "    },\n" +
                "    \"breed\": {\n" +
                "      \"type\": \"string\"\n" +
                "    },\n" +
                "    \"hobbies\": {\n" +
                "      \"type\": \"array\",\n" +
                "      \"items\": {\n" +
                "        \"type\": \"string\"\n" +
                "      }\n" +
                "    }\n" +
                "  },\n" +
                "  \"required\": [\n" +
                "    \"schemaId\",\n" +
                "    \"schemaVersion\"\n" +
                "  ],\n" +
                "  \"index\": {\n" +
                "    \"dogName\": {\n" +
                "      \"unique\": true,\n" +
                "      \"order\": \"asc\",\n" +
                "      \"fields\": [\n" +
                "        \"/dogName\"\n" +
                "      ]\n" +
                "    },\n" +
                "    \"ownerName\": {\n" +
                "      \"unique\": true,\n" +
                "      \"order\": \"asc\",\n" +
                "      \"fields\": [\n" +
                "        \"/ownerName\"\n" +
                "      ]\n" +
                "    },\n" +
                "    \"weight\": {\n" +
                "      \"unique\": true,\n" +
                "      \"order\": \"asc\",\n" +
                "      \"fields\": [\n" +
                "        \"/weight\"\n" +
                "      ]\n" +
                "    },\n" +
                "    \"breed\": {\n" +
                "      \"unique\": true,\n" +
                "      \"order\": \"asc\",\n" +
                "      \"fields\": [\n" +
                "        \"/breed\"\n" +
                "      ]\n" +
                "    },\n" +
                "    \"hobbies\": {\n" +
                "      \"unique\": true,\n" +
                "      \"order\": \"asc\",\n" +
                "      \"fields\": [\n" +
                "        \"/hobbies\"\n" +
                "      ]\n" +
                "    }\n" +
                "  }\n" +
                "}";
    }

    public static String getCompoundSchema() {
        String compoundSchema =
                "{\n" +
                "  \"$schema\": \"http://json-schema.org/draft-04/schema#\",\n" +
                "  \"title\": \"tdeapp:project:v1\",\n" +
                "  \"type\": \"object\",\n" +
                "  \"schemaId\": \"schema-of-schema\",\n" +
                "  \"schemaVersion\": 1,\n" +
                "  \"objectType\": \"" + SCHEMA_ID + "\",\n" +
                "  \"dataVersion\": " + SCHEMA_VERSION + ",\n" +
                "  \"javaInterfaces\": [\n" +
                "    \"com.tracelink.tde.api.TLObject\",\n" +
                "    \"com.tracelink.tde.api.TLPersistence\"\n" +
                "  ],\n" +
                "  \"properties\": {\n" +
                "    \"id\": {\n" +
                "      \"type\": \"string\",\n" +
                "      \"description\": \"Optional id of the project\",\n" +
                "      \"example\": \"8f996821-fd3f-402a-b3cd-8c5cd32f4e1d\"\n" +
                "    },\n" +
                "    \"dataVersion\": {\n" +
                "      \"type\": \"integer\",\n" +
                "      \"description\": \"dataVersion of the data\",\n" +
                "      \"example\": \"1\"\n" +
                "    },\n" +
                "    \"schemaId\": {\n" +
                "      \"type\": \"string\",\n" +
                "      \"description\": \"the schema type\",\n" +
                "      \"example\": \"8f996821-fd3f-402a-b3cd-8c5cd32f4e1d\"\n" +
                "    },\n" +
                "    \"schemaVersion\": {\n" +
                "      \"type\": \"number\"\n" +
                "    },\n" +
                "    \"dogName\": {\n" +
                "      \"type\": \"string\"\n" +
                "    },\n" +
                "    \"ownerName\": {\n" +
                "      \"type\": \"string\"\n" +
                "    },\n" +
                "    \"weight\": {\n" +
                "      \"type\": \"number\"\n" +
                "    },\n" +
                "    \"breed\": {\n" +
                "      \"type\": \"string\"\n" +
                "    },\n" +
                "    \"hobbies\": {\n" +
                "      \"type\": \"array\",\n" +
                "      \"items\": {\n" +
                "        \"type\": \"string\"\n" +
                "      }\n" +
                "    }\n" +
                "  },\n" +
                "  \"required\": [\n" +
                "    \"schemaId\",\n" +
                "    \"schemaVersion\"\n" +
                "  ],\n" +
                "  \"index\": {\n" +
                "    \"dogNameAndBreed\": {\n" +
                "      \"unique\": true,\n" +
                "      \"order\": \"asc\",\n" +
                "      \"fields\": [\n" +
                "        \"/dogName\",\n" +
                "        \"/breed\"\n" +
                "      ]\n" +
                "    }\n" +
                "  }\n" +
                "}";
        return compoundSchema;
    }

    public static String getFailedCompoundIndexEmptyFieldSchema() {
        String failureCompoundSchema =
                "{\n" +
                        "  \"$schema\": \"http://json-schema.org/draft-04/schema#\",\n" +
                        "  \"title\": \"tdeapp:project:v1\",\n" +
                        "  \"type\": \"object\",\n" +
                        "  \"schemaId\": \"schema-of-schema\",\n" +
                        "  \"schemaVersion\": 1,\n" +
                        "  \"objectType\": \"" + SCHEMA_ID + "\",\n" +
                        "  \"dataVersion\": " + SCHEMA_VERSION + ",\n" +
                        "  \"javaInterfaces\": [\n" +
                        "    \"com.tracelink.tde.api.TLObject\",\n" +
                        "    \"com.tracelink.tde.api.TLPersistence\"\n" +
                        "  ],\n" +
                        "  \"properties\": {\n" +
                        "    \"id\": {\n" +
                        "      \"type\": \"string\",\n" +
                        "      \"description\": \"Optional id of the project\",\n" +
                        "      \"example\": \"8f996821-fd3f-402a-b3cd-8c5cd32f4e1d\"\n" +
                        "    },\n" +
                        "    \"dataVersion\": {\n" +
                        "      \"type\": \"integer\",\n" +
                        "      \"description\": \"dataVersion of the data\",\n" +
                        "      \"example\": \"1\"\n" +
                        "    },\n" +
                        "    \"schemaId\": {\n" +
                        "      \"type\": \"string\",\n" +
                        "      \"description\": \"the schema type\",\n" +
                        "      \"example\": \"8f996821-fd3f-402a-b3cd-8c5cd32f4e1d\"\n" +
                        "    },\n" +
                        "    \"schemaVersion\": {\n" +
                        "      \"type\": \"number\"\n" +
                        "    },\n" +
                        "    \"dogName\": {\n" +
                        "      \"type\": \"string\"\n" +
                        "    },\n" +
                        "    \"ownerName\": {\n" +
                        "      \"type\": \"string\"\n" +
                        "    },\n" +
                        "    \"weight\": {\n" +
                        "      \"type\": \"number\"\n" +
                        "    },\n" +
                        "    \"breed\": {\n" +
                        "      \"type\": \"string\"\n" +
                        "    },\n" +
                        "    \"hobbies\": {\n" +
                        "      \"type\": \"array\",\n" +
                        "      \"items\": {\n" +
                        "        \"type\": \"string\"\n" +
                        "      }\n" +
                        "    }\n" +
                        "  },\n" +
                        "  \"required\": [\n" +
                        "    \"schemaId\",\n" +
                        "    \"schemaVersion\"\n" +
                        "  ],\n" +
                        "  \"index\": {\n" +
                        "    \"dogNameAndBreed\": {\n" +
                        "      \"unique\": true,\n" +
                        "      \"order\": \"asc\",\n" +
                        "      \"fields\": [\n" +
                        "        \"/dogName\",\n" +
                        "        \"/notExistedField\"\n" +
                        "      ]\n" +
                        "    }\n" +
                        "  }\n" +
                        "}";
        return failureCompoundSchema;
    }

    public static String getFailedCompoundIndexSetValuesSchema() {
        String failureCompoundSchema =
                "{\n" +
                        "  \"$schema\": \"http://json-schema.org/draft-04/schema#\",\n" +
                        "  \"title\": \"tdeapp:project:v1\",\n" +
                        "  \"type\": \"object\",\n" +
                        "  \"schemaId\": \"schema-of-schema\",\n" +
                        "  \"schemaVersion\": 1,\n" +
                        "  \"objectType\": \"" + SCHEMA_ID + "\",\n" +
                        "  \"dataVersion\": " + SCHEMA_VERSION + ",\n" +
                        "  \"javaInterfaces\": [\n" +
                        "    \"com.tracelink.tde.api.TLObject\",\n" +
                        "    \"com.tracelink.tde.api.TLPersistence\"\n" +
                        "  ],\n" +
                        "  \"properties\": {\n" +
                        "    \"id\": {\n" +
                        "      \"type\": \"string\",\n" +
                        "      \"description\": \"Optional id of the project\",\n" +
                        "      \"example\": \"8f996821-fd3f-402a-b3cd-8c5cd32f4e1d\"\n" +
                        "    },\n" +
                        "    \"dataVersion\": {\n" +
                        "      \"type\": \"integer\",\n" +
                        "      \"description\": \"dataVersion of the data\",\n" +
                        "      \"example\": \"1\"\n" +
                        "    },\n" +
                        "    \"schemaId\": {\n" +
                        "      \"type\": \"string\",\n" +
                        "      \"description\": \"the schema type\",\n" +
                        "      \"example\": \"8f996821-fd3f-402a-b3cd-8c5cd32f4e1d\"\n" +
                        "    },\n" +
                        "    \"schemaVersion\": {\n" +
                        "      \"type\": \"number\"\n" +
                        "    },\n" +
                        "    \"dogName\": {\n" +
                        "      \"type\": \"string\"\n" +
                        "    },\n" +
                        "    \"ownerName\": {\n" +
                        "      \"type\": \"string\"\n" +
                        "    },\n" +
                        "    \"weight\": {\n" +
                        "      \"type\": \"number\"\n" +
                        "    },\n" +
                        "    \"breed\": {\n" +
                        "      \"type\": \"string\"\n" +
                        "    },\n" +
                        "    \"hobbies\": {\n" +
                        "      \"type\": \"array\",\n" +
                        "      \"items\": {\n" +
                        "        \"type\": \"string\"\n" +
                        "      }\n" +
                        "    }\n" +
                        "  },\n" +
                        "  \"required\": [\n" +
                        "    \"schemaId\",\n" +
                        "    \"schemaVersion\"\n" +
                        "  ],\n" +
                        "  \"index\": {\n" +
                        "    \"dogNameAndBreed\": {\n" +
                        "      \"unique\": true,\n" +
                        "      \"order\": \"asc\",\n" +
                        "      \"fields\": [\n" +
                        "        \"/dogName\",\n" +
                        "        \"/hobbies\"\n" +
                        "      ]\n" +
                        "    }\n" +
                        "  }\n" +
                        "}";
        return failureCompoundSchema;
    }
}
