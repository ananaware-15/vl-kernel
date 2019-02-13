package com.tracelink.tde.sdk.annotations;

import com.google.common.collect.Lists;
import com.tracelink.tde.sdk.functional.Try;

import java.io.File;
import java.lang.annotation.Annotation;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.List;

import static java.lang.String.format;

/***
 * Support processing for annotations.
 */
public class AnnotationProcessor {

    /***
     * Scan the classpath from a source package name recursively looking for classes that contain the annotation
     * @param packageName - Name of package to scan
     * @param annotationClass - Annotation to scan for
     * @return List of classes with matching annotation
     */
    public List<Class> findAnnotatedClasses(String packageName, Class<? extends Annotation> annotationClass) {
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
     * @param packageName The base package
     * @return The classes
     */
    private List<Class> getClassesRecursive(String packageName, Predicate<? super Class> predicate) {

        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        String path = packageName.replace('.', '/');

        return classLoader.resources(path)
                .map(resource -> new File(resource.getFile()))
                .map(directory -> findClasses(directory, packageName, predicate))
                .flatMap(x -> x.stream())
                .collect(Collectors.toList());
    }

    /**
     * Recursive method used to find all classes in a given directory and subdirs.
     *
     * @param fileDir   The base directory
     * @param packageName The package name for classes found inside the base directory
     * @return The classes
     */
    private List<Class> findClasses(File fileDir, String packageName, Predicate<? super Class> predicate) {

        final Optional<ArrayList<Class>> aClass = Optional.ofNullable(fileDir)
                .filter(File::exists)
                .filter(File::isFile)
                .map(file -> file.getName())
                .filter(name -> name.endsWith(".class"))
                .map(x -> toClass(packageName))
                .map(x -> Lists.newArrayList(x));

        if (aClass.isPresent()) {
            return aClass.get();
        }

        List<Class> classes = Stream.of(fileDir.listFiles())
                .map(dir -> findClasses(dir, packageName + "." + dir.getName(), predicate))
                .filter(Objects::nonNull)
                .flatMap(Collection::stream)
                .filter(file -> predicate.test(file))
                .collect(Collectors.toList());
        return classes;
    }


    private Class toClass(String packageName) {
        return Try.of(() -> Class.forName(packageName.substring(0, packageName.length() - 6)))
                .onFailure(Throwable::printStackTrace)
                .orElse((Class) null);
    }


}
