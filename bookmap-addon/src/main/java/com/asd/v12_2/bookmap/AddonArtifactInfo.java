package com.asd.v12_2.bookmap;

import java.io.InputStream;
import java.net.JarURLConnection;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.util.Enumeration;
import java.util.jar.Attributes;
import java.util.jar.JarFile;
import java.util.jar.Manifest;

final class AddonArtifactInfo {
    private static final String UNKNOWN = "unknown";

    private final String jarName;
    private final String implementationVersion;
    private final String buildTime;

    private AddonArtifactInfo(String jarName, String implementationVersion, String buildTime) {
        this.jarName = knownOrUnknown(jarName);
        this.implementationVersion = knownOrUnknown(implementationVersion);
        this.buildTime = knownOrUnknown(buildTime);
    }

    static AddonArtifactInfo resolve(Class<?> anchor, String expectedMainClass) {
        AddonArtifactInfo info = unknown();
        info = info.merge(fromCodeSource(anchor, expectedMainClass));
        if (info.isComplete()) {
            return info;
        }
        info = info.merge(fromClassResource(anchor, expectedMainClass));
        if (info.isComplete()) {
            return info;
        }
        return info.merge(fromManifestResources(anchor != null ? anchor.getClassLoader() : null, expectedMainClass));
    }

    static AddonArtifactInfo fromClassResourceUrl(URL classResourceUrl, String expectedMainClass) {
        if (classResourceUrl == null) {
            return unknown();
        }
        try {
            if ("jar".equalsIgnoreCase(classResourceUrl.getProtocol())) {
                JarURLConnection connection = (JarURLConnection) classResourceUrl.openConnection();
                URL jarFileUrl = connection.getJarFileURL();
                AddonArtifactInfo info = fromLocationUrl(jarFileUrl, expectedMainClass);
                if (info.isComplete()) {
                    return info;
                }
                Manifest manifest = connection.getManifest();
                return info.merge(fromManifest(manifest, extractFileName(jarFileUrl), expectedMainClass));
            }
            if ("file".equalsIgnoreCase(classResourceUrl.getProtocol())) {
                return fromFilePath(classResourceUrlToClassesRoot(classResourceUrl, AddonArtifactInfo.class.getName()),
                        expectedMainClass);
            }
        } catch (Exception ignored) {
        }
        return unknown();
    }

    String jarName() {
        return jarName;
    }

    String implementationVersion() {
        return implementationVersion;
    }

    String buildTime() {
        return buildTime;
    }

    private static AddonArtifactInfo fromCodeSource(Class<?> anchor, String expectedMainClass) {
        if (anchor == null) {
            return unknown();
        }
        try {
            CodeSource source = anchor.getProtectionDomain() != null
                    ? anchor.getProtectionDomain().getCodeSource()
                    : null;
            if (source == null) {
                return unknown();
            }
            return fromLocationUrl(source.getLocation(), expectedMainClass);
        } catch (Exception ignored) {
            return unknown();
        }
    }

    private static AddonArtifactInfo fromClassResource(Class<?> anchor, String expectedMainClass) {
        if (anchor == null) {
            return unknown();
        }
        URL classResourceUrl = anchor.getResource(anchor.getSimpleName() + ".class");
        if (classResourceUrl != null && "file".equalsIgnoreCase(classResourceUrl.getProtocol())) {
            return fromFilePath(classResourceUrlToClassesRoot(classResourceUrl, anchor.getName()), expectedMainClass);
        }
        return fromClassResourceUrl(classResourceUrl, expectedMainClass);
    }

    private static AddonArtifactInfo fromManifestResources(ClassLoader loader, String expectedMainClass) {
        try {
            Enumeration<URL> manifests = loader != null
                    ? loader.getResources(JarFile.MANIFEST_NAME)
                    : ClassLoader.getSystemResources(JarFile.MANIFEST_NAME);
            while (manifests.hasMoreElements()) {
                URL manifestUrl = manifests.nextElement();
                AddonArtifactInfo info = fromManifestResource(manifestUrl, expectedMainClass);
                if (!info.isUnknown()) {
                    return info;
                }
            }
        } catch (Exception ignored) {
        }
        return unknown();
    }

    private static AddonArtifactInfo fromManifestResource(URL manifestUrl, String expectedMainClass) {
        if (manifestUrl == null) {
            return unknown();
        }
        try (InputStream input = manifestUrl.openStream()) {
            Manifest manifest = new Manifest(input);
            String jarName = UNKNOWN;
            if ("jar".equalsIgnoreCase(manifestUrl.getProtocol())) {
                JarURLConnection connection = (JarURLConnection) manifestUrl.openConnection();
                jarName = extractFileName(connection.getJarFileURL());
            }
            return fromManifest(manifest, jarName, expectedMainClass);
        } catch (Exception ignored) {
            return unknown();
        }
    }

    private static AddonArtifactInfo fromLocationUrl(URL locationUrl, String expectedMainClass) {
        if (locationUrl == null) {
            return unknown();
        }
        try {
            if ("jar".equalsIgnoreCase(locationUrl.getProtocol())) {
                return fromClassResourceUrl(locationUrl, expectedMainClass);
            }
            if ("file".equalsIgnoreCase(locationUrl.getProtocol())) {
                return fromFilePath(Path.of(locationUrl.toURI()), expectedMainClass);
            }
        } catch (Exception ignored) {
        }
        return new AddonArtifactInfo(extractFileName(locationUrl), UNKNOWN, UNKNOWN);
    }

    private static AddonArtifactInfo fromFilePath(Path path, String expectedMainClass) {
        if (path == null) {
            return unknown();
        }
        try {
            String fileName = path.getFileName() != null ? path.getFileName().toString() : UNKNOWN;
            if (Files.isRegularFile(path) && fileName.endsWith(".jar")) {
                try (JarFile jarFile = new JarFile(path.toFile())) {
                    return fromManifest(jarFile.getManifest(), fileName, expectedMainClass);
                }
            }
            if (Files.isDirectory(path)) {
                Path manifestPath = path.resolve(JarFile.MANIFEST_NAME);
                if (Files.isRegularFile(manifestPath)) {
                    try (InputStream input = Files.newInputStream(manifestPath)) {
                        return fromManifest(new Manifest(input), UNKNOWN, expectedMainClass);
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return new AddonArtifactInfo(extractFileName(path), UNKNOWN, UNKNOWN);
    }

    private static AddonArtifactInfo fromManifest(Manifest manifest, String jarName, String expectedMainClass) {
        if (manifest == null || !matchesExpectedManifest(manifest, expectedMainClass)) {
            return unknown();
        }
        Attributes attributes = manifest.getMainAttributes();
        return new AddonArtifactInfo(
                jarName,
                attributes.getValue("Implementation-Version"),
                attributes.getValue("Build-Time"));
    }

    private static boolean matchesExpectedManifest(Manifest manifest, String expectedMainClass) {
        Attributes attributes = manifest.getMainAttributes();
        String mainClass = attributes.getValue(Attributes.Name.MAIN_CLASS);
        if (expectedMainClass == null || expectedMainClass.isBlank()) {
            return hasUsefulAttributes(attributes);
        }
        if (expectedMainClass.equals(mainClass)) {
            return true;
        }
        return mainClass == null && hasUsefulAttributes(attributes)
                && attributes.getValue("Bookmap-API-Version") != null;
    }

    private static boolean hasUsefulAttributes(Attributes attributes) {
        return attributes != null
                && attributes.getValue("Implementation-Version") != null
                && attributes.getValue("Build-Time") != null;
    }

    private static Path classResourceUrlToClassesRoot(URL classResourceUrl, String className) {
        try {
            String external = classResourceUrl.toExternalForm();
            String classSuffix = "/" + className.replace('.', '/') + ".class";
            if (!external.endsWith(classSuffix)) {
                return null;
            }
            String root = external.substring(0, external.length() - classSuffix.length());
            return Path.of(new URL(root).toURI());
        } catch (Exception ignored) {
            return null;
        }
    }

    private AddonArtifactInfo merge(AddonArtifactInfo other) {
        if (other == null) {
            return this;
        }
        return new AddonArtifactInfo(
                isUnknown(jarName) ? other.jarName : jarName,
                isUnknown(implementationVersion) ? other.implementationVersion : implementationVersion,
                isUnknown(buildTime) ? other.buildTime : buildTime);
    }

    private boolean isComplete() {
        return !isUnknown(jarName) && !isUnknown(implementationVersion) && !isUnknown(buildTime);
    }

    private boolean isUnknown() {
        return isUnknown(jarName) && isUnknown(implementationVersion) && isUnknown(buildTime);
    }

    private static AddonArtifactInfo unknown() {
        return new AddonArtifactInfo(UNKNOWN, UNKNOWN, UNKNOWN);
    }

    private static String extractFileName(URL url) {
        if (url == null) {
            return UNKNOWN;
        }
        try {
            if ("file".equalsIgnoreCase(url.getProtocol())) {
                return extractFileName(Path.of(url.toURI()));
            }
            String path = url.getPath();
            if (path == null || path.isEmpty()) {
                return UNKNOWN;
            }
            int slash = path.lastIndexOf('/');
            return slash >= 0 ? path.substring(slash + 1) : path;
        } catch (Exception ignored) {
            return UNKNOWN;
        }
    }

    private static String extractFileName(Path path) {
        if (path == null || path.getFileName() == null) {
            return UNKNOWN;
        }
        return path.getFileName().toString();
    }

    private static String knownOrUnknown(String value) {
        return isUnknown(value) ? UNKNOWN : value;
    }

    private static boolean isUnknown(String value) {
        return value == null || value.isBlank() || UNKNOWN.equalsIgnoreCase(value);
    }
}
