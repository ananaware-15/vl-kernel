package com.tracelink.dnp.sdk.database.worldview.schemas;

import com.tracelink.dnp.sdk.context.SchemasRepo;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.file.Path;
import java.nio.file.Paths;

public class LoadSchemasFromResourceTest {

    SchemasRepo schemasRepo = SchemasRepo.getInstance();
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

        schemasRepo.putSchemasForAppFromDirPath(APPNAME1, testSchemaPath);
        System.out.println(schemasRepo.getSchemasForApp(APPNAME1).size());

        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME1).size() == 3);
    }

    @Test
    public void appendAllSchemasTest() {

        // At first its empty
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME2).isEmpty());

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest").getPath());

        schemasRepo.appendSchemasForAppFromDirPath(APPNAME2, testSchemaPath);

        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME2).size() == 3);
    }

    @Test
    public void appendSchemasTest() {

        // At first its empty
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME3).isEmpty());

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/events").getPath());
        schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMap(schemas -> schemasRepo.putSchemasForApp(APPNAME3, schemas));

        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME3).size() == 2);

        // Load schemas
        testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/types").getPath());
        schemasRepo.appendSchemasForAppFromDirPath(APPNAME3, testSchemaPath);
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME3).size() == 3);
    }

    @Test
    public void putSchemasTest() {

        // At first its empty
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME4).isEmpty());

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/events").getPath());
        schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMap(schemas -> schemasRepo.putSchemasForApp(APPNAME4, schemas));

        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME4).size() == 2);

        // Load schemas
        testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/types").getPath());
        schemasRepo.putSchemasForAppFromDirPath(APPNAME4, testSchemaPath);
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME4).size() == 1);
    }

    @Test
    public void removeSchemasForAppTest() {
        // At first its empty
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME5).isEmpty());

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTest/events").getPath());
        schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMap(schemas -> schemasRepo.putSchemasForApp(APPNAME5, schemas));

        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME5).size() == 2);

        // remove schemas
        schemasRepo.removeSchemasForApp(APPNAME5);
        Assert.assertTrue(schemasRepo.getSchemasForApp(APPNAME5).isEmpty());
    }
}
