
/*
 * Copyright (C) 2026 Lightstreamer Srl
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
*/

package com.lightstreamer.kafka.connect;

import static com.google.common.truth.Truth.assertThat;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

class ConnectPluginLoggingTest {

    private static final String ROOT_PACKAGE = "com/lightstreamer/kafka";

    // The packages loaded by the Kafka Connect worker. Everything outside "adapters" is packaged in
    // the plugin.
    private static final List<String> PLUGIN_PACKAGES = List.of("connect", "common");

    // Classes that use the fluent API but are called only by the adapter, never by the Connect
    // sink. If the sink starts using them, convert their logging calls and remove them from here.
    private static final List<String> ADAPTER_ONLY_CLASSES =
            List.of("common/mapping/Items", "common/monitors/KafkaConnectorMonitor");

    // The fluent logging API is declared by this type, which therefore appears in the constant pool
    // of every class that calls Logger.atInfo() and the like.
    private static final String FLUENT_API_TYPE = "org/slf4j/spi/LoggingEventBuilder";

    private static Path classesRoot() throws URISyntaxException {
        return Paths.get(
                        LightstreamerSinkConnector.class
                                .getProtectionDomain()
                                .getCodeSource()
                                .getLocation()
                                .toURI())
                .resolve(ROOT_PACKAGE);
    }

    // The Kafka Connect runtime always loads org.slf4j from the worker, which provides slf4j 1.7
    // (without the fluent API) and does not allow plugins to override it. The classes run by the
    // sink must therefore use the classic Logger methods.
    @Test
    void shouldNotUseSlf4jFluentApiInConnectPluginClasses() throws IOException, URISyntaxException {
        Path root = classesRoot();

        List<String> offenders = new ArrayList<>();
        for (String pluginPackage : PLUGIN_PACKAGES) {
            try (Stream<Path> files = Files.walk(root.resolve(pluginPackage))) {
                files.filter(p -> p.toString().endsWith(".class"))
                        .map(p -> root.relativize(p).toString())
                        .filter(name -> !isAdapterOnly(name))
                        .filter(name -> usesFluentApi(root.resolve(name)))
                        .forEach(offenders::add);
            }
        }

        assertThat(offenders).isEmpty();
    }

    // Matches the class and its nested classes, for example Items.class and Items$Foo.class.
    private static boolean isAdapterOnly(String classFileName) {
        return ADAPTER_ONLY_CLASSES.stream()
                .anyMatch(
                        c ->
                                classFileName.startsWith(c + ".")
                                        || classFileName.startsWith(c + "$"));
    }

    private static boolean usesFluentApi(Path classFile) {
        try {
            String content = new String(Files.readAllBytes(classFile), StandardCharsets.ISO_8859_1);
            return content.contains(FLUENT_API_TYPE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
