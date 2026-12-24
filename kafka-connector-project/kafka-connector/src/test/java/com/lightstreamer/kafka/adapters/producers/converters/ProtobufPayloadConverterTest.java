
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
import com.google.protobuf.DynamicMessage;
import com.lightstreamer.example.Person;
import com.lightstreamer.kafka.adapters.producers.converters.ProtobufPayloadConverters.BinaryProtobufSerializer;
import com.lightstreamer.kafka.adapters.producers.converters.ProtobufPayloadConverters.ProtobufPayloadConverter;
import com.lightstreamer.kafka.common.config.ConfigException;

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;

import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.util.Map;

class ProtobufPayloadConverterTest {

    private static final File DESCRIPTOR_FILE = new File("src/test/resources/person.proto.desc");
    private static final String MOCK_SCOPE = "protobuf-payload-converter";
    private static final String TOPIC = "topic";
    private static final String VALID_JSON =
            "{\"name\":\"John Doe\",\"age\":30,\"phoneNumbers\":[\"123\",\"456\"]}";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private ProtobufPayloadConverter converter;

    @AfterEach
    void after() {
        if (converter != null) {
            converter.close();
        }
        MockSchemaRegistry.dropScope(MOCK_SCOPE);
    }

    private ProtobufPayloadConverter binaryConverter() {
        converter =
                new ProtobufPayloadConverter(
                        DESCRIPTOR_FILE, "Person", new BinaryProtobufSerializer());
        converter.configure(Map.of(), false);
        return converter;
    }

    @Test
    void shouldSerializeJsonAsRawProtobufBinary() throws IOException {
        byte[] bytes = binaryConverter().serialize(TOPIC, MAPPER.readTree(VALID_JSON));

        Person person = Person.parseFrom(bytes);
        assertThat(person.getName()).isEqualTo("John Doe");
        assertThat(person.getAge()).isEqualTo(30);
        assertThat(person.getPhoneNumbersList()).containsExactly("123", "456").inOrder();
    }

    @Test
    void shouldSerializeJsonInConfluentWireFormat() throws Exception {
        converter =
                new ProtobufPayloadConverter(
                        DESCRIPTOR_FILE, "Person", new KafkaProtobufSerializer<DynamicMessage>());
        Map<String, String> registryConfigs =
                Map.of(
                        AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,
                        "mock://" + MOCK_SCOPE);
        converter.configure(registryConfigs, false);

        byte[] bytes = converter.serialize(TOPIC, MAPPER.readTree(VALID_JSON));

        // Confluent wire format starts with the magic byte, and the descriptor is registered.
        assertThat(bytes[0]).isEqualTo((byte) 0);
        SchemaRegistryClient registry = MockSchemaRegistry.getClientForScope(MOCK_SCOPE);
        assertThat(registry.getAllSubjects()).containsExactly(TOPIC + "-value");

        try (KafkaProtobufDeserializer<DynamicMessage> deserializer =
                new KafkaProtobufDeserializer<>()) {
            deserializer.configure(registryConfigs, false);
            DynamicMessage message = deserializer.deserialize(TOPIC, bytes);
            assertThat(message.getField(message.getDescriptorForType().findFieldByName("name")))
                    .isEqualTo("John Doe");
            assertThat(message.getField(message.getDescriptorForType().findFieldByName("age")))
                    .isEqualTo(30);
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"name\":\"John Doe\",\"age\":\"not a number\"}",
                "{\"name\":\"John Doe\",\"unknownField\":1}"
            })
    void shouldFailOnJsonNotMatchingMessageType(String text) throws IOException {
        JsonNode json = MAPPER.readTree(text);

        SerializationException e =
                assertThrows(
                        SerializationException.class,
                        () -> binaryConverter().serialize(TOPIC, json));
        assertThat(e).hasMessageThat().startsWith("Failed to convert value JSON to Protobuf");
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"a string\"", "42", "[1,2]"})
    void shouldFailOnNonObjectJson(String text) throws IOException {
        JsonNode json = MAPPER.readTree(text);
        assertThrows(SerializationException.class, () -> binaryConverter().serialize(TOPIC, json));
    }

    @Test
    void shouldFailOnUnreadableDescriptorFileAtConstruction() {
        File missing = new File("src/test/resources/does-not-exist.desc");
        RuntimeException e =
                assertThrows(
                        RuntimeException.class,
                        () ->
                                new ProtobufPayloadConverter(
                                        missing, "Person", new BinaryProtobufSerializer()));
        assertThat(e).hasMessageThat().isEqualTo("Failed to read Protobuf descriptor file");
        assertThat(e).hasCauseThat().isInstanceOf(IOException.class);
    }

    @Test
    void shouldFailOnUnknownMessageTypeAtConstruction() {
        // The configuration only validates that the type name is set, so a mistyped name must be
        // rejected when the converter is built, before any message is published.
        ConfigException e =
                assertThrows(
                        ConfigException.class,
                        () ->
                                new ProtobufPayloadConverter(
                                        DESCRIPTOR_FILE,
                                        "NoSuchType",
                                        new BinaryProtobufSerializer()));
        assertThat(e)
                .hasMessageThat()
                .isEqualTo(
                        "Message type [NoSuchType] not found in descriptor file "
                                + DESCRIPTOR_FILE.getAbsolutePath());
    }

    @Test
    void shouldBeUsableRightAfterConstruction() throws IOException {
        // The descriptor is resolved in the constructor, so configure() adds nothing the
        // conversion depends on.
        converter =
                new ProtobufPayloadConverter(
                        DESCRIPTOR_FILE, "Person", new BinaryProtobufSerializer());

        byte[] bytes = converter.serialize(TOPIC, MAPPER.readTree(VALID_JSON));

        assertThat(Person.parseFrom(bytes).getName()).isEqualTo("John Doe");
    }

    @Test
    void shouldReturnNullOnNullJson() {
        assertThat(binaryConverter().serialize(TOPIC, null)).isNull();
    }
}
