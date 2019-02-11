package com.tracelink.tde.sdk.annotations;

import com.google.common.collect.Lists;
import com.tracelink.tde.sdk.functional.Try;

import java.io.File;
import java.io.IOException;
import java.lang.annotation.Annotation;
import java.util.Collections;
import java.util.List;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/***
 * Support processing for annotations.
 */
public class AnnotationProcessor {

    /***
     * Scan the classpath from a source package name recursively looking for classes that contain the annotation
     * @param packageName  This starting package name
     * @param annotationClass This is the annotation class we are trying to find
     * @return The list of classes that implement the annotation
     * @throws IOException error reading file
     */
    public List<Class> findAnnotatedClasses(String packageName, Class<? extends Annotation> annotationClass)
            throws IOException {
        return getClassesRecursive(packageName, c -> c.getAnnotation(annotationClass) != null);
    }

    /**
     * Returns the annotation for the class.
     * @param clazz The class reference
     * @param annotationClass The annotation class
     * @param <T> The class to return
     * @return The annotation
     */
    public <T> T getAnnotation(Class clazz, Class<? extends Annotation> annotationClass) {
        return (T) clazz.getAnnotation(annotationClass);
    }

    /**
     * Scans all classes accessible from the context class loader which belong to the given package and subpackages.
     *
     * @param packageName The base package
     * @param predicate The matching predicate
     * @return The classes matching the predicate
     * @throws IOException error reading file
     */
    private List<Class> getClassesRecursive(String packageName, Predicate<? super Class> predicate) throws IOException {

        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        String path = packageName.replace('.', '/');

        return Collections.list(classLoader.getResources(path)).stream()
                .map(resource -> new File(resource.getFile()))
                .map(directory -> findClasses(directory, packageName, predicate))
                .flatMap(Collection::stream)
                .collect(Collectors.toList());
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
                .map(x -> toClass(packageName))
                .map(Lists::newArrayList);

        if (aClass.isPresent()) {
            return aClass.get();
        }

        List<Class> classes = Stream.of(fileDir.listFiles())
                .map(dir -> findClasses(dir, packageName + "." + dir.getName(), predicate))
                .filter(Objects::nonNull)
                .flatMap(Collection::stream)
                .filter(predicate::test)
                .collect(Collectors.toList());
        return classes;
    }


    private Class toClass(String packageName) {
        return Try.of(() -> Class.forName(packageName.substring(0, packageName.length() - 6)))
                .onFailure(Throwable::printStackTrace)
                .orElse((Class) null);
    }


}
