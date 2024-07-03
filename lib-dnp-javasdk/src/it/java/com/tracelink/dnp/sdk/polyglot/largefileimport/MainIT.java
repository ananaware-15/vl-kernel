package com.tracelink.dnp.sdk.polyglot.largefileimport;

import com.tracelink.dnp.sdk.utils.TestUtils;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.stream.Stream;

import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.ROOT;


public class MainIT {

    private static final Path SOURCE_DIR =
            Path.of("./lib-dnp-javasdk/src/it/resources/js/largefileimport/").toAbsolutePath().normalize();

    public static void main(String[] args) {
        try {
            setup();

            EnumSet<TestType> tests;
            if (args.length > 0) {
                tests = EnumSet.noneOf(TestType.class);
                for (String arg : args) {
                    tests.add(TestType.valueOf(arg));
                }
            } else {
                tests = EnumSet.of(TestType.COORDINATOR);
            }

            tests.stream().map(MainIT::getTestForType).forEach(test -> {
                System.out.println("******************** " + test.name());
                test.run();
            });
        } catch (Exception ex) {
            ex.printStackTrace();
        }

        System.out.println("**** DONE");
        Common.cleanup();
        System.exit(0);
    }

    private static void setup() throws IOException {
        TestUtils.setupMicrometerMetrics();
        Files.createDirectories(ROOT);
        try (Stream<Path> paths = Files.walk(SOURCE_DIR)) {
            paths.forEach(path -> {
                try {
                    if (path.toFile().isFile()) {
                        Path output = ROOT.resolve(path.getFileName());
                        Files.copy(path, output, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                    }
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
        }
    }

    private static LargeFileImportTester getTestForType(TestType testType) {
        LargeFileImportTester test;

        switch (testType) {
            case EXECUTOR_POOL_REAL:
            case EXECUTOR_POOL_FAKE:
            case EXECUTOR_DIRECT:
            case EXECUTOR_INTERNAL:
                test = new ExecutorTester(testType);
                break;
            case COORDINATOR:
                test = new CoordinatorTester();
                break;
            case DIRECT_TL:
            case DIRECT_GRAAL:
                test = new DirectTester(testType);
                break;
            default:
                throw new IllegalArgumentException("Unknown test type");
        }
        return test;
    }
}
