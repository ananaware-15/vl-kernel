package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import com.tracelink.dnp.sdk.context.worldview.common.CoreClientsCache;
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
import java.util.concurrent.TimeUnit;

import static java.lang.String.format;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({CoreClientsCacheTest.class})

public class CoreClientsCacheTest {

    private static CoreClientsCache clientsCache;
    private static List<String> clientKeys;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + CoreClientsCacheTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(CoreClientsCacheTest.class);

        // initialize cache
        clientsCache = new CoreClientsCache(1000, 60, TimeUnit.MINUTES, Arrays.asList(S3Client.class, S3AsyncClient.class), logger);
        clientKeys = new ArrayList<>();

        // add dummy S3 clients
        System.out.println("\n--- Adding dummy S3Clients to cache ---");
        int conflicts = 0;
        for (int i = 0; i < 20; i++) {
            Region region = getRandomRegion();
            String dataspace = getRandomDataspace();
            S3Client s3Client = Mockito.mock(S3Client.class);
            String key = String.format("%s::%s::%s", region, dataspace, S3Client.class.getName());

            if (clientsCache.getClient(key, S3Client.class) != null) {
                conflicts++;
                System.err.println("Conflict!! Key already exists - " + key);
                continue;
            }

            clientsCache.putClient(region, dataspace, S3Client.class, s3Client);
            clientKeys.add(key);
            System.out.println("S3Client with key - " + key);
        }

        // add dummy S3 Rx clients
        System.out.println("\n--- Adding dummy S3RxClients to cache ---");
        for (int i = 0; i < 20; i++) {
            Region region = getRandomRegion();
            String dataspace = getRandomDataspace();
            S3AsyncClient s3AsyncClient = Mockito.mock(S3AsyncClient.class);
            String key = String.format("%s::%s::%s", region, dataspace, S3AsyncClient.class.getName());

            if (clientsCache.getClient(key, S3AsyncClient.class) != null) {
                conflicts++;
                System.err.println("Conflict!! Key already exists - " + key);
                continue;
            }

            clientsCache.putClient(region, dataspace, S3AsyncClient.class, s3AsyncClient);
            clientKeys.add(key);
            System.out.println("S3ClientRx with key - " + key);
        }

        System.out.println("Total conflicts = " + conflicts);
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + CoreClientsCacheTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Test
    public void testAddS3ClientToCache() {

        System.out.println("\n--- testAddS3ClientToCache ---");

        Region region = Region.US_EAST_1;
        String dataspace = "default";
        S3Client s3Client = Mockito.mock(S3Client.class);
        String key = String.format("%s::%s::%s", region, dataspace, S3Client.class.getName());   // region::dataspace::class

        System.out.println("Trying to add S3Client to cache with key - " + key);
        try {
            clientsCache.putClient(region, dataspace, S3Client.class, s3Client);
            System.out.println("Added to cache with key - " + key);
            clientKeys.add(key);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }
    }

    @Test
    public void testAddS3ClientRxToCache() {

        System.out.println("\n--- testAddS3ClientRxToCache ---");

        Region region = Region.US_EAST_1;
        String dataspace = "default";
        S3AsyncClient s3ClientRx = Mockito.mock(S3AsyncClient.class);
        String key = String.format("%s::%s::%s", region, dataspace, S3AsyncClient.class.getName());   // region::dataspace::class

        System.out.println("Trying to add S3RxClient to cache with key - " + key);
        try {
            clientsCache.putClient(region, dataspace, S3AsyncClient.class, s3ClientRx);
            System.out.println("Added to cache with key - " + key);
            clientKeys.add(key);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }
    }

    @Test
    public void testAddInvalidClientToCache() {

        System.out.println("\n--- testAddInvalidClientToCache ---");

        Region region = Region.US_EAST_1;
        String dataspace = "default";
        AwsClient awsClient = Mockito.mock(AwsClient.class);
        String key = String.format("%s::%s::%s", region, dataspace, AwsClient.class.getName());   // region::dataspace::class

        System.out.println("Trying to add S3Client to cache with key - " + key);
        try {
            clientsCache.putClient(region, dataspace, AwsClient.class, awsClient);
            Assert.fail("Was able to add ElasticsearchClient client -> Wrong!!");
            clientKeys.add(key);
        } catch (Exception e) {
            System.out.println("Exception while adding S3Client to cache with key - " + key);
            System.out.println("Exception (expected) = " + e.getMessage());
        }
    }

    @Test
    public void testFetchClientFromCache() {

        System.out.println("\n--- testFetchClientFromCache ---");

        String clientKeyToFetch = getRandomKey();
        System.out.println("Trying to fetch client with key = " + clientKeyToFetch);

        try {
            getClientAndCheckNotNull(clientKeyToFetch);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }
    }

    @Test
    public void testFetchManyClientFromCache() {

        System.out.println("\n--- testFetchManyClientFromCache ---");

        for (int i = 0; i < 10; i++) {
            String clientKeyToFetch = getRandomKey();
            System.out.println("Trying to fetch client with key = " + clientKeyToFetch);

            try {
                getClientAndCheckNotNull(clientKeyToFetch);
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

        List<String> evictedKeys = new ArrayList<>();
        try {
            evictedKeys = clientsCache.evictClientByRegion(regionToEvict);
            System.out.println(String.format("EvictedKeys (%d) = %s", evictedKeys.size(), evictedKeys));
            clientKeys.removeAll(evictedKeys);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }

        // try to fetch evicted clients
        if (evictedKeys.size() > 0) {
            String clientKeyToFetch = evictedKeys.get(new Random().nextInt(evictedKeys.size()));
            System.out.println("Trying to fetch an evicted client with key = " + clientKeyToFetch);
            try {
                S3Client clientFromCache = clientsCache.getClient(clientKeyToFetch, S3Client.class);
                Assert.assertNull("Fetched an evicted from cache", clientFromCache);
            } catch (Exception e) {
                Assert.fail(e.getMessage());
            }
        }
    }

    @Test
    public void testEvictClientsByDataspace() {

        System.out.println("\n--- testEvictClientsByDataspace ---");

        String dataspaceToEvict = getRandomDataspace();
        System.out.println("Trying to evict clients belonging to Dataspace = " + dataspaceToEvict);

        List<String> evictedKeys = new ArrayList<>();
        try {
            evictedKeys = clientsCache.evictClientByDataspace(dataspaceToEvict);
            System.out.println(String.format("EvictedKeys (%d) = %s", evictedKeys.size(), evictedKeys));
            clientKeys.removeAll(evictedKeys);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }

        // try to fetch evicted clients
        if (evictedKeys.size() > 0) {
            String clientKeyToFetch = evictedKeys.get(new Random().nextInt(evictedKeys.size()));
            System.out.println("Trying to fetch an evicted client with key = " + clientKeyToFetch);

            try {
                S3Client clientFromCache = clientsCache.getClient(clientKeyToFetch, S3Client.class);
                Assert.assertNull("Fetched an evicted from cache", clientFromCache);
            } catch (Exception e) {
                Assert.fail(e.getMessage());
            }
        }
    }

    @Test
    public void testEvictClientsByClass() {

        System.out.println("\n--- testEvictClientsByClass ---");

        Class<?> cls = S3Client.class;
        System.out.println("Trying to evict clients belonging to class = " + cls);

        List<String> evictedKeys = new ArrayList<>();
        try {
            evictedKeys = clientsCache.evictClientByClass(cls);
            System.out.println(String.format("EvictedKeys (%d) = %s", evictedKeys.size(), evictedKeys));
            clientKeys.removeAll(evictedKeys);
        } catch (Exception e) {
            Assert.fail(e.getMessage());
        }

        // try to fetch evicted clients
        if (evictedKeys.size() > 0) {
            String clientKeyToFetch = evictedKeys.get(new Random().nextInt(evictedKeys.size()));
            System.out.println("Trying to fetch an evicted client with key = " + clientKeyToFetch);

            try {
                S3Client clientFromCache = clientsCache.getClient(clientKeyToFetch, S3Client.class);
                Assert.assertNull("Fetched an evicted from cache", clientFromCache);
            } catch (Exception e) {
                Assert.fail(e.getMessage());
            }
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

    public static String getRandomKey() {
        return clientKeys.get(new Random().nextInt(clientKeys.size()));
    }

    private void getClientAndCheckNotNull(String clientKeyToFetch){
        if (clientKeyToFetch.contains(S3AsyncClient.class.getSimpleName())) {
            S3AsyncClient clientFromCache = (S3AsyncClient) clientsCache.getClient(clientKeyToFetch,
                    S3AsyncClient.class);
            Assert.assertNotNull("Fetched null from cache", clientFromCache);
        }
        if (clientKeyToFetch.contains(S3Client.class.getSimpleName())) {
            S3Client clientFromCache = (S3Client) clientsCache.getClient(clientKeyToFetch, S3Client.class);
            Assert.assertNotNull("Fetched null from cache", clientFromCache);
        }
    }

}
