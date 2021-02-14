package com.tracelink.dnp.sdk.annotations;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.Schedulers;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

import java.io.File;
import java.lang.annotation.Annotation;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.lang.String.format;

/***
 * Support processing for annotations.
 */
public class  AnnotationProcessor {

    private String deployedAt;
    private String basePackageName = "";
    private final ClassLoader classLoader;
    private final ModuleContext moduleContext;

    /**
     * The classloader must be correct for processing in Vert.x
     * for the isolation group.
     * @param classLoader Vert.x class loader
     * @param moduleContext module context
     */
    public AnnotationProcessor(ClassLoader classLoader, ModuleContext moduleContext) {
        this.classLoader = classLoader;
        this.moduleContext = moduleContext;
    }

    public ClassLoader getClassLoader() {
        return classLoader;
    }

    /***
     * Scan the classpath from a source package name recursively looking for classes that contain the annotation
     *
     * @param jarName the name of the jar if any.
     * @param packageName - Name of package to scan
     * @param annotationClass - Annotation to scan for
     * @param logger - logger
     * @return Single of List of classes with matching annotation
     */
    public Single<List<Class<?>>> findAnnotatedClasses(String jarName,
                                                       String packageName,
                                                       Class<? extends Annotation> annotationClass,
                                                       ContextLogger logger) {
        return Single.fromCallable(
                () -> {
                    logger.info("Scanning for [{}], jarName=[{}] packageName=[{}]",
                            annotationClass.getName(), jarName, packageName);
                    return getClassesRecursive(packageName, c -> c.getAnnotation(annotationClass) != null, jarName);
                }
        ).subscribeOn(Schedulers.get(moduleContext).io());
    }

    /**
     * Returns the annotation for the class.
     * @param <T> -
     * @param clazz - Class to search for annotation
     * @param annotationClass - Annotation to search on class
     * @return Annotation found on class
     */
    public static <T extends Annotation> Try<T> getAnnotation(Class<?> clazz, Class<T> annotationClass) {
        return Try.of(() -> clazz.getAnnotation(annotationClass))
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
     * @param jarName jar name to load classes from
     * @return A Try that on success has the classes matching the predicate. File read failure is capture by Try
     */
    private List<Class<?>> getClassesRecursive(String startingPackage, Predicate<? super Class<?>> predicate,
                String jarName) {

        String packageName = startingPackage.replace('.', '/');

        var files = determineStartPath(packageName, jarName)
                    .map(File::new)
                    .filter(Objects::nonNull).map((Function<File, ArrayList<File>>) Lists::newArrayList)
                    .getOrElseGet(e -> Lists.newArrayList());

        return walkDirectory(files, packageName, predicate);
    }

    private List<Class<?>> walkDirectory(List<File> files, String packageName, Predicate<? super Class<?>> predicate) {
        return files.stream()
                .map(directory -> findClasses(directory, packageName, predicate))
                .flatMap(Collection::stream)
                .distinct()
                .collect(Collectors.toList());
    }

    /**
     * If this is a in a JAR, it will unzip it into a temp directory
     * @param packageName The starting package name
     * @param jarName the jar to load classes from
     * @return The starting path for the classes
     */
    private Try<String> determineStartPath(String packageName, String jarName) {
        return Try.of(() -> classLoader.getResource(packageName))
                .map(URL::getFile)
                .flatMap(startPath -> expandIfPathInJar(startPath, packageName, jarName));
    }

    private Try<String> expandIfPathInJar(String startPath, String packageName, String jarName) {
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
            String finalJarName = jarName;
            return Try.of(() -> ResourceUtils.expandJarToTempDirectory(finalJarName)
                        .orElseThrow(ex -> new RuntimeException("Failed to expand jar to temp directory: ", ex)))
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
    private List<Class<?>> findClasses(File fileDir, String packageName, Predicate<? super Class<?>> predicate) {

        final Optional<ArrayList<Class<?>>> aClass = Optional.ofNullable(fileDir)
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
                .filter(predicate)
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
            return false;
        }
    }

    private File[] getFilesIn(File fileDir) {
        return Optional.ofNullable(fileDir)
                .map(File::listFiles)
                .orElse(new File[0]);
    }

    private Class<?> toClass(String packageName) {
        return Try.of(() -> classLoader.loadClass(cleanupPackageName(packageName)))
                .onFailure(Throwable::printStackTrace)
                .getOrElseGet(ex -> null);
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
