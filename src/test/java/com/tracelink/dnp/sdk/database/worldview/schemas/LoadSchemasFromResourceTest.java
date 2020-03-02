package com.tracelink.dnp.sdk.database.worldview.schemas;

import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.events.TLEventProcessor;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.observers.TestObserver;
import io.vertx.reactivex.core.Vertx;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;

public class LoadSchemasFromResourceTest {

    private static SchemasRepo schemasRepo;
    final String APPNAME1 = "app1";
    final String APPNAME2 = "app2";
    final String APPNAME3 = "app3";
    final String APPNAME4 = "app4";
    final String APPNAME5 = "app5";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", LoadSchemasFromResourceTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        var contextLogger = Utils.createLogger(Vertx.vertx(), "", "", "", LoadSchemasFromResourceTest.class, null);
        schemasRepo = SchemasRepo.getInstance(contextLogger);
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", LoadSchemasFromResourceTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Test
    public void loadAllSchemasTest() {

        // At first its empty
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME1).isEmpty());

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest").getPath());

        TestObserver<Void> test = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> {
                    return schemasRepo.putSchemasForApp(APPNAME1, schemas);
                })
                .doOnComplete(() -> Assert.assertEquals(3, schemasRepo.getSchemasForApp(APPNAME1).size()))
                .test();
        test.dispose();
    }

    @Test
    public void appendAllSchemasTest() {

        // At first its empty
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME2).isEmpty());

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest").getPath());

        TestObserver<Void> test = schemasRepo.appendSchemasForAppFromDirPath(APPNAME2, testSchemaPath)
                .doOnComplete(() -> Assert.assertEquals(3, schemasRepo.getSchemasForApp(APPNAME2).size()))
                .test();
        test.dispose();
    }

    @Test
    public void appendSchemasTest() {

        // At first its empty
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME3).isEmpty());

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/events").getPath());
        TestObserver<Void> x = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> schemasRepo.putSchemasForApp(APPNAME3, schemas))
                .doOnComplete(() -> Assert.assertEquals(2, schemasRepo.getSchemasForApp(APPNAME3).size()))
        .test();
        x.dispose();

        // Load schemas
        testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/types").getPath());
        TestObserver<Void> y = schemasRepo.appendSchemasForAppFromDirPath(APPNAME3, testSchemaPath)
                .doOnComplete(() -> Assert.assertEquals(3, schemasRepo.getSchemasForApp(APPNAME3).size()))
                .test();
        Try<String> schema1 = schemasRepo.getSchemaForEventAndApp(APPNAME3, "123");

        // no schema returned for invalid event name
        schema1
                .onSuccess(Assert::assertNull);
        Map<String, String> schemasTest = schemasRepo.getSchemasForApp(APPNAME3);
        Try<String> schema2 = schemasRepo.getSchemaForEventAndApp(APPNAME3, "events/demo:hello-response:v1.json");
        // schema returned for valid event name
        schema2
                .onSuccess(Assert::assertNotNull);
        y.dispose();
    }

    @Test
    public void putSchemasTest() {

        // At first its empty
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME4).isEmpty());

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/events").getPath());
        TestObserver<Void> x = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> schemasRepo.putSchemasForApp(APPNAME4, schemas))
                .doOnComplete(() -> Assert.assertEquals(2, schemasRepo.getSchemasForApp(APPNAME4).size()))
                .test();
        x.dispose();

        Assert.assertEquals(2, schemasRepo.getSchemasForApp(APPNAME4).size());

        // Load schemas
        testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/types").getPath());
        TestObserver<Void> y = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> schemasRepo.putSchemasForApp(APPNAME4, schemas))
                .doOnComplete(() -> Assert.assertEquals(1, schemasRepo.getSchemasForApp(APPNAME4).size()))
                .test();
        x.dispose();
    }

    @Test
    public void removeSchemasForAppTest() {
        // At first its empty
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME5).isEmpty());

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/events").getPath());
        TestObserver<Void> test = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> schemasRepo.putSchemasForApp(APPNAME5, schemas))
                .doOnComplete(() -> Assert.assertEquals(2, schemasRepo.getSchemasForApp(APPNAME4).size()))
                .test();
        test.dispose();

        // remove schemas
        schemasRepo.removeSchemasForApp(APPNAME5)
                .onSuccess(() -> Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME5).isEmpty()));
    }
}
