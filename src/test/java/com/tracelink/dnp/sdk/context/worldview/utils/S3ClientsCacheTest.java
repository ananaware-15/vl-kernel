package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.utils.ReactiveTypeFlag;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.regions.Region;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static java.lang.String.format;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({S3ClientsCacheTest.class})

public class S3ClientsCacheTest {

    private static S3ClientsCache s3ClientsCache;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", S3ClientsCacheTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        // initialize S3ClientsCache
        s3ClientsCache = S3ClientsCache.getInstance();

        // add dummy S3 clients
        System.out.println("\n--- Adding dummy S3Clients to cache ---");
        int planned = 100;
        int conflicts = 0;
        for (int i = 0; i < planned; i++) {
            Region region = getRandomRegion();
            String dataspace = getRandomDataspace();
            S3Client s3Client = Mockito.mock(S3Client.class);
            String key = String.format("%s::%s::%s", region, dataspace, ReactiveTypeFlag.NON_RX);

            if (s3ClientsCache.getClient(key) != null) {
                conflicts++;
                System.err.println("Conflict!! Key already exists - " + key);
                continue;
            }

            s3ClientsCache.putClient(ReactiveTypeFlag.NON_RX, key, s3Client);
            System.out.println("S3Client with key - " + key);
        }

        // add dummy S3 Rx clients
        System.out.println("\n--- Adding dummy S3RxClients to cache ---");
        for (int i = 0; i < planned; i++) {
            Region region = getRandomRegion();
            String dataspace = getRandomDataspace();
            S3ClientRx s3ClientRx = Mockito.mock(S3ClientRx.class);
            String key = String.format("%s::%s::%s", region, dataspace, ReactiveTypeFlag.RX);

            if (s3ClientsCache.getClient(key) != null) {
                conflicts++;
                System.err.println("Conflict!! Key already exists - " + key);
                continue;
            }

            s3ClientsCache.putClient(ReactiveTypeFlag.RX, key, s3ClientRx);
            System.out.println("S3ClientRx with key - " + key);
        }

        System.out.println("\nTotal planned = " + planned * 2);
        System.out.println("Total conflicts = " + conflicts);
        System.out.println("Total clients in cache = " + s3ClientsCache.getAllClients().size());

        Assert.assertEquals(String.format("invalid number of clients in cache, expecting %s, but found %s", planned * 2 - conflicts, s3ClientsCache.getAllClients().size()), s3ClientsCache.getAllClients().size(), planned * 2 - conflicts);
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(format("**** End Test %s", S3ClientsCacheTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Test
    public void testSingletonS3ClientsCache() {
        S3ClientsCache s3ClientsCache2 = S3ClientsCache.getInstance();

        Assert.assertNotNull("s3ClientsCache is null", s3ClientsCache);
        Assert.assertNotNull("s3ClientsCache2 is null", s3ClientsCache2);
        Assert.assertEquals("s3ClientsCache is not equal to s3ClientsCache2, hence not singleton", s3ClientsCache, S3ClientsCache.getInstance());
    }

    @Test
    public void testAddS3ClientToCache() {

        System.out.println("\n--- testAddS3ClientToCache ---");

        String dataspace = "default";
        S3Client s3Client = Mockito.mock(S3Client.class);
        String key = String.format("%s::%s::%s", Region.US_EAST_1, dataspace, ReactiveTypeFlag.NON_RX);   // region::dataspace::reactiveType

        System.out.println("Trying to add S3Client to cache with key - " + key);
        System.out.println("Clients Before Adding = " + s3ClientsCache.getAllClients().size());
        try {
            s3ClientsCache.putClient(ReactiveTypeFlag.NON_RX, key, s3Client);
            System.out.println("Added to cache with key - " + key);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }
        System.out.println("Clients After Adding = " + s3ClientsCache.getAllClients().size());
    }

    @Test
    public void testAddInvalidS3ClientToCache() {

        System.out.println("\n--- testAddInvalidS3ClientToCache ---");

        String dataspace = "default";
        S3ClientRx s3ClientRx = Mockito.mock(S3ClientRx.class);
        String key = String.format("%s::%s::%s", Region.US_EAST_1, dataspace, ReactiveTypeFlag.NON_RX);   // region::dataspace::reactiveType

        System.out.println("Trying to add S3Client to cache with key - " + key);
        System.out.println("Clients Before Adding = " + s3ClientsCache.getAllClients().size());
        try {
            s3ClientsCache.putClient(ReactiveTypeFlag.NON_RX, key, s3ClientRx);
            Assert.fail("Was able to add RX client with NON_RX key -> Wrong!!");
        } catch (Exception e) {
            System.out.println("Exception while adding S3ClientRx to cache with key - " + key);
            System.out.println("Exception (expected) = " + e.getMessage());
        }
        System.out.println("Clients After Adding = " + s3ClientsCache.getAllClients().size());
    }

    @Test
    public void testAddS3ClientRxToCache() {

        System.out.println("\n--- testAddS3ClientRxToCache ---");

        String dataspace = "default";
        S3ClientRx s3ClientRx = Mockito.mock(S3ClientRx.class);
        String key = String.format("%s::%s::%s", Region.US_EAST_1, dataspace, ReactiveTypeFlag.RX);   // region::dataspace::reactiveType

        System.out.println("Trying to add S3RxClient to cache with key - " + key);
        System.out.println("Clients Before Adding = " + s3ClientsCache.getAllClients().size());
        try {
            s3ClientsCache.putClient(ReactiveTypeFlag.RX, key, s3ClientRx);
            System.out.println("Added to cache with key - " + key);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }
        System.out.println("Clients After Adding = " + s3ClientsCache.getAllClients().size());
    }

    @Test
    public void testAddInvalidS3ClientRxToCache() {

        System.out.println("\n--- testAddInvalidS3ClientRxToCache ---");

        String dataspace = "default";
        S3Client s3Client = Mockito.mock(S3Client.class);
        String key = String.format("%s::%s::%s", Region.US_EAST_1, dataspace, ReactiveTypeFlag.RX);   // region::dataspace::reactiveType

        System.out.println("Trying to add S3Client to cache with key - " + key);
        System.out.println("Clients Before Adding = " + s3ClientsCache.getAllClients().size());
        try {
            s3ClientsCache.putClient(ReactiveTypeFlag.RX, key, s3Client);
            Assert.fail("Was able to add NON_RX client with RX key -> Wrong!!");
        } catch (Exception e) {
            System.out.println("Exception while adding S3Client to cache with key - " + key);
            System.out.println("Exception (expected) = " + e.getMessage());
        }
        System.out.println("Clients After Adding = " + s3ClientsCache.getAllClients().size());
    }

    @Test
    public void testFetchClientFromCache() {

        System.out.println("\n--- testFetchClientFromCache ---");

        String clientKeyToFetch = getRandomKey();
        System.out.println("Trying to fetch client with key = " + clientKeyToFetch);

        try {
            AwsClient clientFromCache = s3ClientsCache.getClient(clientKeyToFetch);
            Assert.assertNotNull("Fetched null from cache", clientFromCache);

            if (clientKeyToFetch.split("::")[2].equals("NON_RX")) {
                Assert.assertTrue(String.format("Invalid client fetched, expecting instance of class %s, but found %s", S3Client.class.getSimpleName(), clientFromCache.getClass().getSimpleName()), clientFromCache instanceof S3Client);
            } else if (clientKeyToFetch.split("::")[2].equals("RX")) {
                Assert.assertTrue(String.format("Invalid client fetched, expecting instance of class %s, but found %s", S3ClientRx.class.getSimpleName(), clientFromCache.getClass().getSimpleName()), clientFromCache instanceof S3ClientRx);
            } else {
                Assert.fail(String.format("Invalid client fetched, unexpected instance of class %s", clientFromCache.getClass().getSimpleName()));
            }

            System.out.println("Fetched client belonging to " + clientFromCache.getClass());
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }
    }

    @Test
    public void testFetchManyClientFromCache() {

        System.out.println("\n--- testFetchManyClientFromCache ---");

        int numberOfClientsToFetch = Math.min(s3ClientsCache.getAllClients().size(), 50);
        for (int i = 0; i < numberOfClientsToFetch; i++) {
            String clientKeyToFetch = getRandomKey();
            System.out.println("Trying to fetch client with key = " + clientKeyToFetch);

            try {
                AwsClient clientFromCache = s3ClientsCache.getClient(clientKeyToFetch);
                Assert.assertNotNull("Fetched null from cache", clientFromCache);

                if (clientKeyToFetch.split("::")[2].equals("NON_RX")) {
                    Assert.assertTrue(String.format("Invalid client fetched, expecting instance of class %s, but found %s", S3Client.class.getSimpleName(), clientFromCache.getClass().getSimpleName()), clientFromCache instanceof S3Client);
                } else if (clientKeyToFetch.split("::")[2].equals("RX")) {
                    Assert.assertTrue(String.format("Invalid client fetched, expecting instance of class %s, but found %s", S3ClientRx.class.getSimpleName(), clientFromCache.getClass().getSimpleName()), clientFromCache instanceof S3ClientRx);
                } else {
                    Assert.fail(String.format("Invalid client fetched, unexpected instance of class %s", clientFromCache.getClass().getSimpleName()));
                }

                System.out.println("Fetched client belonging to " + clientFromCache.getClass() + "\n");
            } catch (Exception e) {
                Assert.fail(e.getMessage());
            }
        }
    }

    @Test
    public void testEvictClientsByRegion() {

        System.out.println("\n--- testEvictClientsByRegion ---");

        Region regionToEvict = getRandomRegion();
        System.out.println("Trying to evict clients belonging to Region = " + regionToEvict);
        System.out.println("Clients Before Eviction = " + s3ClientsCache.getAllClients().size());

        List<String> evictedKeys = new ArrayList<>();
        try {
            evictedKeys = s3ClientsCache.evictClientByRegion(regionToEvict);
            System.out.println(String.format("EvictedKeys (%d) = %s", evictedKeys.size(), evictedKeys));
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }

        // check if any client key still belongs to the evicted region
        s3ClientsCache.getAllClients().keySet().forEach(key -> {
            if (key.split("::")[0].equals(String.valueOf(regionToEvict))) {
                Assert.fail(String.format("A client with key - %s still exists even after eviction", key));
            }
        });

        System.out.println("Clients After Eviction = " + s3ClientsCache.getAllClients().size());

        String clientKeyToFetch = evictedKeys.get(new Random().nextInt(evictedKeys.size()));
        System.out.println("Trying to fetch an evicted client with key = " + clientKeyToFetch);

        try {
            AwsClient clientFromCache = s3ClientsCache.getClient(clientKeyToFetch);
            Assert.assertNull("Fetched an evicted from cache", clientFromCache);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }
    }

    @Test
    public void testEvictClientsByDataspace() {

        System.out.println("\n--- testEvictClientsByDataspace ---");

        String dataspaceToEvict = getRandomDataspace();
        System.out.println("Trying to evict clients belonging to Dataspace = " + dataspaceToEvict);
        System.out.println("Clients Before Eviction = " + s3ClientsCache.getAllClients().size());

        List<String> evictedKeys = new ArrayList<>();
        try {
            evictedKeys = s3ClientsCache.evictClientByDataspace(dataspaceToEvict);
            System.out.println(String.format("EvictedKeys (%d) = %s", evictedKeys.size(), evictedKeys));
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }

        // check if any client key still belongs to the evicted region
        s3ClientsCache.getAllClients().keySet().forEach(key -> {
            if (key.split("::")[1].equals(String.valueOf(dataspaceToEvict))) {
                Assert.fail(String.format("A client with key - %s still exists even after eviction", key));
            }
        });

        System.out.println("Clients After Eviction = " + s3ClientsCache.getAllClients().size());

        String clientKeyToFetch = evictedKeys.get(new Random().nextInt(evictedKeys.size()));
        System.out.println("Trying to fetch an evicted client with key = " + clientKeyToFetch);

        try {
            AwsClient clientFromCache = s3ClientsCache.getClient(clientKeyToFetch);
            Assert.assertNull("Fetched an evicted from cache", clientFromCache);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }
    }

    @Test
    public void testEvictClientsByReactiveType() {

        System.out.println("\n--- testEvictClientsByReactiveType ---");

        ReactiveTypeFlag reactiveTypeFlag = getRandomReactiveTypeFlag();
        System.out.println("Trying to evict clients belonging to ReactiveType = " + reactiveTypeFlag);
        System.out.println("Clients Before Eviction = " + s3ClientsCache.getAllClients().size());

        List<String> evictedKeys = new ArrayList<>();
        try {
            evictedKeys = s3ClientsCache.evictClientByReactiveType(reactiveTypeFlag);
            System.out.println(String.format("EvictedKeys (%d) = %s", evictedKeys.size(), evictedKeys));
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }

        // check if any client key still belongs to the evicted region
        s3ClientsCache.getAllClients().keySet().forEach(key -> {
            if (key.split("::")[2].equals(String.valueOf(reactiveTypeFlag))) {
                Assert.fail(String.format("A client with key - %s still exists even after eviction", key));
            }
        });

        System.out.println("Clients After Eviction = " + s3ClientsCache.getAllClients().size());

        String clientKeyToFetch = evictedKeys.get(new Random().nextInt(evictedKeys.size()));
        System.out.println("Trying to fetch an evicted client with key = " + clientKeyToFetch);

        try {
            AwsClient clientFromCache = s3ClientsCache.getClient(clientKeyToFetch);
            Assert.assertNull("Fetched an evicted from cache", clientFromCache);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }
    }

    public static Region getRandomRegion() {
        List<Region> regions = Region.regions();
        return regions.get(new Random().nextInt(regions.size()));
    }

    public static String getRandomDataspace() {
        List<String> dataspaces = Arrays.asList("default", "test-dataspace", "test-dataspace2", "mydataspace");
        return dataspaces.get(new Random().nextInt(dataspaces.size()));
    }

    public static ReactiveTypeFlag getRandomReactiveTypeFlag() {
        return ReactiveTypeFlag.values()[(new Random().nextInt(ReactiveTypeFlag.values().length))];
    }

    public static String getRandomKey() {
        String[] keysInCache = new String[s3ClientsCache.getAllClients().size()];
        s3ClientsCache.getAllClients().keySet().toArray(keysInCache);
        return keysInCache[new Random().nextInt(keysInCache.length)];
    }

}
