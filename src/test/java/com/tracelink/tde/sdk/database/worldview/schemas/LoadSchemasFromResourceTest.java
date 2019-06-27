package com.tracelink.tde.sdk.database.worldview.schemas;

import com.tracelink.tde.sdk.context.SchemasRepo;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

public class LoadSchemasFromResourceTest {

    SchemasRepo schemasRepo = SchemasRepo.getInstance();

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
    public void loadAllSchemas() {
        System.out.println(schemasRepo.getSchemasFromResource(""));
    }
}
