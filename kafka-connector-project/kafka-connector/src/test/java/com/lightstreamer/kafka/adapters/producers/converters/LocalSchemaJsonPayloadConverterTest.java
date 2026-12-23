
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

package com.lightstreamer.kafka.adapters.producers.converters;

import static com.google.common.truth.Truth.assertThat;

import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.LocalSchemaJsonPayloadConverter;

import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

class LocalSchemaJsonPayloadConverterTest {

    private static final File SCHEMA_FILE = new File("src/test/resources/test_schema.json");
    private static final String TOPIC = "topic";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private LocalSchemaJsonPayloadConverter converter;

    @BeforeEach
    void before() {
        converter = new LocalSchemaJsonPayloadConverter(SCHEMA_FILE);
        // The schema is read in the constructor; configure() is still needed by the wrapped
        // KafkaJsonSerializer, which creates its ObjectMapper there.
        converter.configure(Map.of(), false);
    }

    @AfterEach
    void after() {
        converter.close();
    }

    @Test
    void shouldFailOnUnreadableSchemaFileAtConstruction() {
        File missing = new File("src/test/resources/does-not-exist.json");
        RuntimeException e =
                assertThrows(
                        RuntimeException.class, () -> new LocalSchemaJsonPayloadConverter(missing));
        assertThat(e).hasMessageThat().isEqualTo("Failed to read JSON schema file");
        assertThat(e).hasCauseThat().isInstanceOf(IOException.class);
    }

    @Test
    void shouldSerializeValidJsonAsPlainJson() throws IOException {
        JsonNode json = MAPPER.readTree("{\"firstName\":\"John\",\"lastName\":\"Doe\"}");

        byte[] bytes = converter.serialize(TOPIC, json);

        assertThat(new String(bytes, StandardCharsets.UTF_8))
                .isEqualTo("{\"firstName\":\"John\",\"lastName\":\"Doe\"}");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"firstName\":\"John\"}",
                "{\"firstName\":\"John\",\"lastName\":42}",
                "{\"firstName\":\"John\",\"lastName\":\"Doe\",\"extra\":true}"
            })
    void shouldFailOnJsonNotMatchingSchema(String text) throws IOException {
        JsonNode json = MAPPER.readTree(text);

        SerializationException e =
                assertThrows(SerializationException.class, () -> converter.serialize(TOPIC, json));
        assertThat(e).hasMessageThat().isEqualTo("Failed to validate JSON against schema");
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"a string\"", "42", "[1,2]"})
    void shouldFailOnNonObjectJson(String text) throws IOException {
        JsonNode json = MAPPER.readTree(text);
        assertThrows(SerializationException.class, () -> converter.serialize(TOPIC, json));
    }

    @Test
    void shouldReturnNullOnNullJson() {
        assertThat(converter.serialize(TOPIC, null)).isNull();
    }
}
