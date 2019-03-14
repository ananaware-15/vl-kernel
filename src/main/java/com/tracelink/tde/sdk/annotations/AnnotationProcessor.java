package com.tracelink.tde.sdk.annotations;

import com.google.common.collect.Lists;
import com.tracelink.tde.api.functional.Try;
import com.tracelink.tde.sdk.utils.ResourceUtils;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.lang.annotation.Annotation;
import java.net.URL;
import java.nio.file.FileVisitResult;
import java.nio.file.FileVisitor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Collections;
import java.util.List;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.lang.String.format;

/***
 * Support processing for annotations.
 */
public class  AnnotationProcessor {

    private String jarName;
    private String deployedAt;
    private String basePackageName = "";
    private ClassLoader classLoader;
    private Logger logger = LoggerFactory.getLogger(AnnotationProcessor.class);

    /**
     * Set to a value if we unzipped a jar
     */
    File tempDir = null;

    /**
     * The classloader must be correct for processing in Vert.x
     * for the isolation group.
     * @param classLoader Vert.x class loader
     */
    public AnnotationProcessor(ClassLoader classLoader) {
        this.classLoader = classLoader;
    }

    /***
     * Scan the classpath from a source package name recursively looking for classes that contain the annotation
     * @param jarName the name of the jar if any.
     * @param packageName - Name of package to scan
     * @param annotationClass - Annotation to scan for
     * @return List of classes with matching annotation
     * @throws IOException error reading file
     */
    public Try<List<Class>> findAnnotatedClasses(String jarName, String packageName,
                                                 Class<? extends Annotation> annotationClass) {
        this.jarName = jarName;
        return getClassesRecursive(packageName, c -> c.getAnnotation(annotationClass) != null);
    }

    /**
     * Returns the annotation for the class.
     * @param <T> -
     * @param clazz - Class to search for annotation
     * @param annotationClass - Annotation to search on class
     * @return Annotation found on class
     */
    @SuppressWarnings("unchecked")
    public <T extends Annotation> Try<T> getAnnotation(Class clazz, Class<T> annotationClass) {
        return Try.of(() -> (T) clazz.getAnnotation(annotationClass))
                .filter(Objects::nonNull)
                .orElse(() -> Try.failure(
                        new IllegalArgumentException(
                                format("No annotation [%s] found on class", annotationClass.getSimpleName()))
                        )
                );
    }

    /**
     * Scans all classes accessible from the context class loader which belong to the given package and subpackages.
     *
     * @param startingPackage The base package
     * @param predicate The matching predicate
     * @return A Try that on success has the classes matching the predicate. File read failure is capture by Try
     */
    private Try<List<Class>> getClassesRecursive(String startingPackage, Predicate<? super Class> predicate) {

        logger.info("Start");
        String packageName = startingPackage.replace('.', '/');

        final Try<String> strings = determineStartPath(packageName);
//
//        if (startingPackage.length() == 0) {
//            List<Class> results = new ArrayList<>();
//            try {
//                Files.walkFileTree(new File(strings.get()).toPath(), new FileVisitor<Path>() {
//                    @Override
//                    public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
//                        return FileVisitResult.CONTINUE;
//                    }
//
//                    @Override
//                    public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
//
//                        String fileName = file.toString().substring(deployedAt.length() + 1);
//                        if (fileName.endsWith(".class")) {
//                            if (isDesiredPackage(fileName)) {
//                                if (validClass(fileName)) {
//                                    Class clazz = toClass(fileName);
//                                    if (predicate.test(clazz)) {
//                                        results.add(toClass(fileName));
//                                    }
//                                }
//                            } else {
//                                return FileVisitResult.SKIP_SUBTREE;
//                            }
//                        }
//                        return FileVisitResult.CONTINUE;
//                    }
//
//                    @Override
//                    public FileVisitResult visitFileFailed(Path file, IOException exc) throws IOException {
//                        return FileVisitResult.CONTINUE;
//                    }
//
//                    @Override
//                    public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
//                        return FileVisitResult.CONTINUE;
//                    }
//                });
//            } catch (IOException e) {
//                System.out.println("Walk error: " + e.getMessage());
//            }
//            return Try.success(results);
//        }

        return determineStartPath(packageName)
                .map(File::new)
                .filter(Objects::nonNull)
                .map(files -> Lists.newArrayList(files))
                .map(files -> walkDirectory(files, packageName, predicate));
    }

    private List<Class> walkDirectory(List<File> files, String packageName, Predicate<? super Class> predicate) {

        return files.stream()
                .map(directory -> findClasses(directory, packageName, predicate))
                .flatMap(Collection::stream)
                .distinct()
                .collect(Collectors.toList());
    }

    /**
     * If this is a in a JAR, it will unzip it into a temp directory
     * @param packageName The starting package name
     * @return The starting path for the classes
     * @throws IOException If there was an error in io processing
     */
    private Try<String> determineStartPath(String packageName) {
        final URL resource1 = classLoader.getResource(packageName);
        return Try.of(resource1::getFile)
                .flatMap(startPath -> expandIfPathInJar(startPath, packageName));
    }

    private Try<String> expandIfPathInJar(String startPath, String packageName) {
        if (deployedAt != null) {
            return Try.success(deployedAt);
        }
        if (startPath.contains("!") && jarName != null) {
            // This is in a jar file.  Must expand the jar
            if (startPath.startsWith("file:")) {
                startPath = startPath.substring(5);
            }
            jarName = startPath.split("!")[0];
        }
        if (jarName != null) {
            return ResourceUtils.expandJarToTempDirectory(jarName)
                    .map(path -> new File(path.toString()))
                    .map(tempDir -> tempDir.getPath() + "/" + packageName);
        } else {
            return Try.success(startPath);
        }
    }

    /**
     * Recursive method used to find all classes in a given directory and subdirs.
     *
     * @param fileDir   The base directory
     * @param packageName The package name for classes found inside the base directory
     * @return The classes matching the predicate
     */
    private List<Class> findClasses(File fileDir, String packageName, Predicate<? super Class> predicate) {

        final Optional<ArrayList<Class>> aClass = Optional.ofNullable(fileDir)
                .filter(File::exists)
                .filter(File::isFile)
                .map(File::getName)
                .filter(name -> name.endsWith(".class"))
                .map(name -> packageName)
                .filter(this::isDesiredPackage)
                .filter(this::validClass)
                .map(this::toClass)
                .map(Lists::newArrayList);

        if (aClass.isPresent()) {
            return aClass.get();
        }

        return Stream.of(getFilesIn(fileDir))
                .map(dir -> findClasses(dir, packageName + "." + dir.getName(), predicate))
                .filter(Objects::nonNull)
                .flatMap(Collection::stream)
                .filter(predicate::test)
                .parallel()
                .collect(Collectors.toList());
    }

    private boolean isDesiredPackage(String packageName) {
        if (basePackageName.length() == 0) {
            return true;
        }

        if (packageName.startsWith(".")) {
            return packageName.startsWith("." + basePackageName);
        } else {
            return packageName.startsWith(basePackageName);
        }
    }

    /**
     * There can be reasons why we cannot load the class. Ex:
     * org.apache.commons.logging.impl.ServletContextCleaner
     * cannot be loaded due to javax/servlet/ServletContextListener
     * not found.
     * @param packageName The package name
     * @return true if it is valid
     */
    private boolean validClass(String packageName) {
        try {
            classLoader.loadClass(cleanupPackageName(packageName));
            return true;
        } catch (Throwable e) {
            logger.warn("Error loading:"+ packageName + ", " + e.getMessage());
            // logger.error("Error:" + e.getMessage(), e);
            return false;
        }
    }

    private File[] getFilesIn(File fileDir) {
        if (fileDir.listFiles() == null) {
            return new File[0];
        }
        return fileDir.listFiles();
    }

    private Class toClass(String packageName) {
        return Try.of(() -> classLoader.loadClass(cleanupPackageName(packageName)))
                .onFailure(Throwable::printStackTrace)
                .orElse((Class) null);
    }

    private String cleanupPackageName(String packageName) {
        if (packageName.startsWith(".")) {
            packageName = packageName.substring(1);
        }
        packageName = packageName.replace("/", ".");
        packageName = packageName.substring(0, packageName.length() - 6);
        return packageName;
    }

    public void setDeployedAt(String deployedAt) {
        this.deployedAt = deployedAt;
    }

    /**
     * Set this to a starting package name to be loaded.
     * Ex:  com.tracelink
     * Classes will be filtered based on this.
     * @param basePackageName the base package name
     */
    public void setBasePackageName(String basePackageName) {
        this.basePackageName = basePackageName;
    }
}
