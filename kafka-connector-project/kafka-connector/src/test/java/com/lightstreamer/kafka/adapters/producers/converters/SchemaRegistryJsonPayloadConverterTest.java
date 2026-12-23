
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
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.SchemaRegistryJsonPayloadConverter;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializerConfig;

import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;

class SchemaRegistryJsonPayloadConverterTest {

    private static final File SCHEMA_FILE = new File("src/test/resources/test_schema.json");
    private static final String MOCK_SCOPE = "schema-registry-json-payload-converter";
    private static final String TOPIC = "topic";
    private static final String VALID_JSON = "{\"firstName\":\"John\",\"lastName\":\"Doe\"}";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private SchemaRegistryClient registry;
    private SchemaRegistryJsonPayloadConverter converter;

    @BeforeEach
    void before() {
        registry = MockSchemaRegistry.getClientForScope(MOCK_SCOPE);
        converter = newConverter(false);
    }

    @AfterEach
    void after() {
        converter.close();
        MockSchemaRegistry.dropScope(MOCK_SCOPE);
    }

    private static SchemaRegistryJsonPayloadConverter newConverter(boolean isKey) {
        SchemaRegistryJsonPayloadConverter converter =
                new SchemaRegistryJsonPayloadConverter(SCHEMA_FILE);
        // The schema is read in the constructor; configure() is still needed by the wrapped
        // KafkaJsonSchemaSerializer, which connects to the registry there.
        converter.configure(registryConfigs(), isKey);
        return converter;
    }

    private static Map<String, String> registryConfigs() {
        return Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://" + MOCK_SCOPE);
    }

    private static JsonSchema localSchema() throws IOException {
        return new JsonSchema(MAPPER.readTree(SCHEMA_FILE));
    }

    private ParsedSchema registeredSchema(String subject) throws Exception {
        SchemaMetadata metadata = registry.getLatestSchemaMetadata(subject);
        return registry.getSchemaBySubjectAndId(subject, metadata.getId());
    }

    @Test
    void shouldFailOnUnreadableSchemaFileAtConstruction() {
        File missing = new File("src/test/resources/does-not-exist.json");
        RuntimeException e =
                assertThrows(
                        RuntimeException.class,
                        () -> new SchemaRegistryJsonPayloadConverter(missing));
        assertThat(e).hasMessageThat().isEqualTo("Failed to read JSON schema file");
        assertThat(e).hasCauseThat().isInstanceOf(IOException.class);
    }

    @Test
    void shouldSerializeInConfluentWireFormat() throws Exception {
        byte[] bytes = converter.serialize(TOPIC, MAPPER.readTree(VALID_JSON));

        // Magic byte, 4-byte schema id, then the JSON payload with no envelope around it.
        assertThat(bytes[0]).isEqualTo((byte) 0);
        int schemaId = ByteBuffer.wrap(bytes, 1, 4).getInt();
        assertThat(schemaId).isEqualTo(registry.getLatestSchemaMetadata(TOPIC + "-value").getId());
        assertThat(new String(bytes, 5, bytes.length - 5, StandardCharsets.UTF_8))
                .isEqualTo(VALID_JSON);
    }

    @Test
    void shouldRegisterLocalSchema() throws Exception {
        converter.serialize(TOPIC, MAPPER.readTree(VALID_JSON));

        // The subject holds the schema read from the file, not one inferred from JsonNode.
        assertThat(registeredSchema(TOPIC + "-value").canonicalString())
                .isEqualTo(localSchema().canonicalString());
    }

    @Test
    void shouldRegisterLocalSchemaUnderKeySubject() throws Exception {
        converter.close();
        converter = newConverter(true);

        converter.serialize(TOPIC, MAPPER.readTree(VALID_JSON));

        assertThat(registry.getAllSubjects()).containsExactly(TOPIC + "-key");
        assertThat(registeredSchema(TOPIC + "-key").canonicalString())
                .isEqualTo(localSchema().canonicalString());
    }

    @Test
    void shouldRegisterSchemaOnceAcrossRecords() throws Exception {
        converter.serialize(TOPIC, MAPPER.readTree(VALID_JSON));
        converter.serialize(
                TOPIC, MAPPER.readTree("{\"firstName\":\"Jane\",\"lastName\":\"Roe\"}"));

        assertThat(registry.getAllVersions(TOPIC + "-value")).hasSize(1);
    }

    @Test
    void shouldRoundTripThroughConfluentDeserializer() throws Exception {
        JsonNode json = MAPPER.readTree(VALID_JSON);
        byte[] bytes = converter.serialize(TOPIC, json);

        try (KafkaJsonSchemaDeserializer<JsonNode> deserializer =
                new KafkaJsonSchemaDeserializer<>()) {
            deserializer.configure(
                    Map.of(
                            AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,
                            "mock://" + MOCK_SCOPE,
                            KafkaJsonSchemaDeserializerConfig.JSON_VALUE_TYPE,
                            JsonNode.class.getName()),
                    false);
            assertThat(deserializer.deserialize(TOPIC, bytes)).isEqualTo(json);
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"firstName\":\"John\"}",
                "{\"firstName\":\"John\",\"lastName\":42}",
                "{\"firstName\":\"John\",\"lastName\":\"Doe\",\"extra\":true}"
            })
    void shouldFailOnJsonNotMatchingSchemaWithoutRegistering(String text) throws Exception {
        JsonNode json = MAPPER.readTree(text);

        SerializationException e =
                assertThrows(SerializationException.class, () -> converter.serialize(TOPIC, json));
        assertThat(e).hasMessageThat().isEqualTo("Failed to validate JSON against schema");
        // Validation happens before the serializer is involved, so nothing reaches the registry.
        assertThat(registry.getAllSubjects()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"a string\"", "42", "[1,2]"})
    void shouldFailOnNonObjectJson(String text) throws Exception {
        JsonNode json = MAPPER.readTree(text);

        assertThrows(SerializationException.class, () -> converter.serialize(TOPIC, json));
        assertThat(registry.getAllSubjects()).isEmpty();
    }

    @Test
    void shouldReturnNullOnNullJson() throws Exception {
        assertThat(converter.serialize(TOPIC, null)).isNull();
        assertThat(registry.getAllSubjects()).isEmpty();
    }
}
