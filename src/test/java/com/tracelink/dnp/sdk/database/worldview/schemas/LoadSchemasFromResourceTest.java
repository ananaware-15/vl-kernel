package com.tracelink.dnp.sdk.database.worldview.schemas;

import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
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
        var contextLogger = Utils.createLogger("", "", "", LoadSchemasFromResourceTest.class, null, null);
        Vertx vertx = Vertx.vertx();
        schemasRepo = SchemasRepo.getInstance(vertx, contextLogger);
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
        schemasRepo.getSchemasForApp(APPNAME1)
                .test()
                .assertEmpty()
                .assertNoErrors();

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest").getPath());

        TestObserver<Integer> test = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> {
                    return schemasRepo.putSchemasForApp(APPNAME1, schemas);
                })
                .andThen(schemasRepo.getSchemasForApp(APPNAME1))
                .map(Map::size)
                .doOnSuccess(size -> Assert.assertEquals(3, size.intValue()))
                .test();
        test.dispose();
    }

    @Test
    public void appendAllSchemasTest() {

        // At first its empty
        schemasRepo.getSchemasForApp(APPNAME2)
                .test()
                .assertEmpty()
                .assertNoErrors();

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest").getPath());

        TestObserver<Integer> test = schemasRepo.appendSchemasForAppFromDirPath(APPNAME2, testSchemaPath)
                .andThen(schemasRepo.getSchemasForApp(APPNAME2))
                .map(Map::size)
                .doOnSuccess(size -> Assert.assertEquals(3, size.intValue()))
                .test();
        test.dispose();
    }

    @Test
    public void appendSchemasTest() {

        // At first its empty
        schemasRepo.getSchemasForApp(APPNAME3)
                .test()
                .assertEmpty()
                .assertNoErrors();

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/events").getPath());
        TestObserver<Integer> x = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> schemasRepo.putSchemasForApp(APPNAME3, schemas))
                .andThen(schemasRepo.getSchemasForApp(APPNAME3))
                .map(Map::size)
                .doOnSuccess(size -> Assert.assertEquals(2, size.intValue()))
                .test();
        x.dispose();

        // Load schemas
        testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/types").getPath());
        TestObserver<Integer> y = schemasRepo.appendSchemasForAppFromDirPath(APPNAME3, testSchemaPath)
                .andThen(schemasRepo.getSchemasForApp(APPNAME3))
                .map(Map::size)
                .doOnSuccess(size -> Assert.assertEquals(3, size.intValue()))
                .test();
        Maybe<String> schema1 = schemasRepo.getSchemaForEventAndApp(APPNAME3, "123");

        // no schema returned for invalid event name
        schema1
                .test()
                .assertNoErrors()
                .assertEmpty();

        var schema2 = schemasRepo.getSchemaForEventAndApp(APPNAME3, "events/demo:hello-response:v1.json");
        // schema returned for valid event name
        schema2
                .doOnSuccess(item -> Assert.assertNotNull(item))
                .test()
                .assertNoErrors();
        y.dispose();
    }

    @Test
    public void putSchemasTest() {

        // At first its empty
        schemasRepo.getSchemasForApp(APPNAME4)
                .test()
                .assertEmpty()
                .assertNoErrors();

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/events").getPath());
        TestObserver<Integer> x = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> schemasRepo.putSchemasForApp(APPNAME4, schemas))
                .andThen(schemasRepo.getSchemasForApp(APPNAME4))
                .map(Map::size)
                .doOnSuccess(size -> Assert.assertEquals(2, size.intValue()))
                .test();
        x.dispose();

        schemasRepo.getSchemasForApp(APPNAME4)
                .map(Map::size)
                .doOnSuccess(size -> Assert.assertEquals(2, size.intValue()))
                .test()
                .assertNoErrors();

        // Load schemas
        testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/types").getPath());
        TestObserver<Integer> y = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> schemasRepo.putSchemasForApp(APPNAME4, schemas))
                .andThen(schemasRepo.getSchemasForApp(APPNAME4))
                .map(Map::size)
                .doOnSuccess(size -> Assert.assertEquals(1, size.intValue()))
                .test();
        x.dispose();
    }

    @Test
    public void removeSchemasForAppTest() {
        // At first its empty
        schemasRepo.getSchemasForApp(APPNAME5)
                .test()
                .assertEmpty()
                .assertNoErrors();

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/events").getPath());
        TestObserver<Integer> test = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> schemasRepo.putSchemasForApp(APPNAME5, schemas))
                .andThen(schemasRepo.getSchemasForApp(APPNAME4))
                .map(Map::size)
                .doOnSuccess(size -> Assert.assertEquals(2, size.intValue()))
                .test();
        test.dispose();

        // remove schemas
        schemasRepo.removeSchemasForApp(APPNAME5)
                .andThen(schemasRepo.getSchemasForApp(APPNAME5))
                .doOnSuccess(schemas -> Assert.assertTrue(schemas.isEmpty()))
                .test()
                .assertNoErrors();

    }
}
