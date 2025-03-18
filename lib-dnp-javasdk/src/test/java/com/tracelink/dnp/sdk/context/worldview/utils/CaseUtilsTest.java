package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.sdk.utils.CaseUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static java.lang.String.format;

public class CaseUtilsTest {

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", CaseUtilsTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(format("**** End Test %s", CaseUtilsTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Test
    public void convertCamelCaseToSnakeCase() {
        List<String> inputs = new ArrayList<>();
        inputs.add("hello_world");
        inputs.add("");
        inputs.add("hello");
        inputs.add("helloWorld");
        inputs.add("helloWorldAgain");
        inputs.add("helloWorld2");

        List<String> expectedOutputs = new ArrayList<>();
        expectedOutputs.add("hello_world");
        expectedOutputs.add("");
        expectedOutputs.add("hello");
        expectedOutputs.add("hello_world");
        expectedOutputs.add("hello_world_again");
        expectedOutputs.add("hello_world2");

        for (int i = 0; i < inputs.size(); i++) {
            String input = inputs.get(i);
            String output = CaseUtils.camelCaseToSnakeCase(input);
            String expectedOutput = expectedOutputs.get(i);
            Assert.assertEquals(output, expectedOutput);
        }
    }

    @Test
    public void convertSnakeCaseToCamelCase() {
        List<String> inputs = new ArrayList<>();
        inputs.add("helloWorld");
        inputs.add("");
        inputs.add("hello");
        inputs.add("hello_world");
        inputs.add("hello_world_again");
        inputs.add("hello_world2");

        List<String> expectedOutputs = new ArrayList<>();
        expectedOutputs.add("helloWorld");
        expectedOutputs.add("");
        expectedOutputs.add("hello");
        expectedOutputs.add("helloWorld");
        expectedOutputs.add("helloWorldAgain");
        expectedOutputs.add("helloWorld2");


        for (int i = 0; i < inputs.size(); i++) {
            String input = inputs.get(i);
            String output = CaseUtils.snakeCaseToCamelCase(input);
            String expectedOutput = expectedOutputs.get(i);
            Assert.assertEquals(output, expectedOutput);
        }
    }

    @Test
    public void checkIfAStringIsACamelCaseString() {
        String[] inputs = new String[]{"helloWorld", "HelloWorld", "hello-world", "hello_world", "hello world", "", null, "1", "a1"};
        boolean[] expectedResults = new boolean[]{true, false, false, false, false, false, false, false, true};

        for (int i = 0; i < inputs.length; i++) {
            Assert.assertEquals(expectedResults[i], CaseUtils.isCamelCase(inputs[i]));
        }
    }
}
