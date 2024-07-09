package com.tracelink.dnp.sdk.database.worldview.model;

import com.google.common.base.MoreObjects;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.utils.common.util.Guid;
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

import static com.tracelink.wv.utils.common.util.DbUtils.generatePrimaryKey;

/**
 * Represents a dog license for testing
 */
public class Dog implements Payload {

    // Required fields
    // Default values for dog, check the test/resources/xxx.json for schemas.
    public String id = "default_id";
    public String schemaId = "dogSchema";
    public int schemaVersion = 1;
    public String objectType = "dog";
    public int dataVersion = 0;

    public Address address;
    public final Instant licenseIssued = Instant.now();
    public final boolean goodDog = true;
    public String gender;

    @IndexAttribute()
    public String dogName;

    @IndexAttribute()
    public String ownerName;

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
        dog.id = randomDogId();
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

    public static String randomDogId() {
        return Guid.type1();
    }

    public static Dog randomDifferentIdDog(Dog other) {
        Dog dog = Dog.randomDog();
        while (dog.id.equals(other.id)) {
            dog.setId(randomDogId());
        }
        return dog;
    }

    public static Dog randomDogWithHobbies() {
        Dog dog = randomDog();
        dog.hobbies = randomNonEmptyHobbies();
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

    public Dog setId(String id) {
        this.id = id;
        return this;
    }

    public Dog setSchemaId(String schemaId) {
        this.schemaId = schemaId;
        return this;
    }

    public Dog setSchemaVersion(int schemaVersion) {
        this.schemaVersion = schemaVersion;
        return this;
    }

    public Dog setObjectType(String objectType) {
        this.objectType = objectType;
        return this;
    }

    public Dog setDataVersion(int dataVersion) {
        this.dataVersion = dataVersion;
        return this;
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
            if (this.id == null) {
                setId(Guid.type1());
            }
            dogKey = generatePrimaryKey(this.schemaId, this.id).getBytes();
        }
        return dogKey;
    }

    public byte[] dogKey;

    public static String getNonCompoundSchema() {
        return ResourceUtils.loadResource("/schemas/tldb/dogSchemas/non-compound.json");
    }

    public static String getCompoundSchema() {
        return ResourceUtils.loadResource("/schemas/tldb/dogSchemas/compound.json");
    }

    public static String getFailedCompoundIndexEmptyFieldSchema() {
        return ResourceUtils.loadResource("/schemas/tldb/dogSchemas/failed-non-existing-compound.json");
    }

    public static String getFailedCompoundIndexSetValuesSchema() {
        return ResourceUtils.loadResource("/schemas/tldb/dogSchemas/failed-set-compound.json");
    }
}

