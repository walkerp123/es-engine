package com.asd.v12_2.bookmap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import org.junit.jupiter.api.Test;

class AddonArtifactInfoTest {

    @Test
    void resolvesManifestFromJarBackedClassResource() throws Exception {
        Path tempDir = Files.createTempDirectory("addon-artifact-info-test");
        Path jarPath = tempDir.resolve("asd-v12.2.2-addon.jar");
        writeJarWithManifest(jarPath);

        try (URLClassLoader loader = new URLClassLoader(new URL[]{jarPath.toUri().toURL()}, null)) {
            Class<?> anchor = Class.forName(AddonArtifactInfo.class.getName(), true, loader);
            URL classResourceUrl = anchor.getResource(anchor.getSimpleName() + ".class");
            assertNotNull(classResourceUrl);

            AddonArtifactInfo info = AddonArtifactInfo.fromClassResourceUrl(
                    classResourceUrl,
                    "com.asd.v12_2.bookmap.AsdAddon");

            assertEquals("asd-v12.2.2-addon.jar", info.jarName());
            assertEquals("12.2.2", info.implementationVersion());
            assertEquals("2026-03-09T17:41:38-06:00", info.buildTime());
        }
    }

    private static void writeJarWithManifest(Path jarPath) throws Exception {
        Manifest manifest = new Manifest();
        Attributes attributes = manifest.getMainAttributes();
        attributes.put(Attributes.Name.MANIFEST_VERSION, "1.0");
        attributes.put(Attributes.Name.MAIN_CLASS, "com.asd.v12_2.bookmap.AsdAddon");
        attributes.putValue("Implementation-Version", "12.2.2");
        attributes.putValue("Build-Time", "2026-03-09T17:41:38-06:00");
        attributes.putValue("Bookmap-API-Version", "7.6.0.30");
        try (JarOutputStream output = new JarOutputStream(Files.newOutputStream(jarPath), manifest)) {
            output.putNextEntry(new JarEntry("com/asd/v12_2/bookmap/AddonArtifactInfo.class"));
            try (InputStream input = AddonArtifactInfo.class.getResourceAsStream("AddonArtifactInfo.class")) {
                assertNotNull(input);
                input.transferTo(output);
            }
            output.closeEntry();
        }
    }
}
