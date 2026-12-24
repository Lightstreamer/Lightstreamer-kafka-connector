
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
import com.lightstreamer.kafka.adapters.producers.converters.AvroPayloadConverters.AvroPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.AvroPayloadConverters.BinaryAvroSerializer;
import com.lightstreamer.kafka.common.config.ConfigException;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.util.Utf8;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.util.Map;

class AvroPayloadConverterTest {

    private static final File SCHEMA_FILE = new File("src/test/resources/test_schema.avsc");
    private static final String MOCK_SCOPE = "avro-payload-converter";
    private static final String TOPIC = "topic";
    // Avro JSON encoding requires union-typed fields to be wrapped with the branch name.
    private static final String VALID_JSON =
            "{\"firstName\":\"John\",\"lastName\":{\"string\":\"Doe\"}}";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private AvroPayloadConverter converter;

    @BeforeEach
    void before() {
        converter = new AvroPayloadConverter(SCHEMA_FILE, new BinaryAvroSerializer());
        // The schema is read in the constructor; configure() is kept for the wrapped serializer,
        // which the registry-backed variants depend on.
        converter.configure(Map.of(), false);
    }

    @AfterEach
    void after() {
        converter.close();
        MockSchemaRegistry.dropScope(MOCK_SCOPE);
    }

    private static GenericRecord readRawAvro(byte[] bytes) throws IOException {
        Schema schema = new Schema.Parser().parse(SCHEMA_FILE);
        return new GenericDatumReader<GenericRecord>(schema)
                .read(null, DecoderFactory.get().binaryDecoder(bytes, null));
    }

    @Test
    void shouldFailOnUnreadableSchemaFileAtConstruction() {
        File missing = new File("src/test/resources/does-not-exist.avsc");
        RuntimeException e =
                assertThrows(
                        RuntimeException.class,
                        () -> new AvroPayloadConverter(missing, new BinaryAvroSerializer()));
        assertThat(e).hasMessageThat().isEqualTo("Failed to read Avro schema file");
        assertThat(e).hasCauseThat().isInstanceOf(IOException.class);
    }

    @Test
    void shouldFailOnNonRecordSchemaAtConstruction() {
        File arraySchema = new File("src/test/resources/multiarray.avsc");
        ConfigException e =
                assertThrows(
                        ConfigException.class,
                        () -> new AvroPayloadConverter(arraySchema, new BinaryAvroSerializer()));
        assertThat(e)
                .hasMessageThat()
                .isEqualTo(
                        "Avro schema %s must be of type RECORD but found ARRAY"
                                .formatted(arraySchema.getAbsolutePath()));
    }

    @Test
    void shouldSerializeJsonAsRawAvroBinary() throws IOException {
        byte[] bytes = converter.serialize(TOPIC, MAPPER.readTree(VALID_JSON));

        GenericRecord record = readRawAvro(bytes);
        assertThat(record.get("firstName")).isEqualTo(new Utf8("John"));
        assertThat(record.get("lastName")).isEqualTo(new Utf8("Doe"));
    }

    @Test
    void shouldSerializeJsonInConfluentWireFormat() throws Exception {
        converter.close();
        converter = new AvroPayloadConverter(SCHEMA_FILE, new KafkaAvroSerializer());
        Map<String, String> registryConfigs =
                Map.of(
                        AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG,
                        "mock://" + MOCK_SCOPE);
        converter.configure(registryConfigs, false);

        byte[] bytes = converter.serialize(TOPIC, MAPPER.readTree(VALID_JSON));

        // Confluent wire format starts with the magic byte, and the local schema is registered.
        assertThat(bytes[0]).isEqualTo((byte) 0);
        SchemaRegistryClient registry = MockSchemaRegistry.getClientForScope(MOCK_SCOPE);
        assertThat(registry.getAllSubjects()).containsExactly(TOPIC + "-value");
        ParsedSchema registered =
                registry.getSchemaBySubjectAndId(
                        TOPIC + "-value",
                        registry.getLatestSchemaMetadata(TOPIC + "-value").getId());
        assertThat(registered.canonicalString())
                .isEqualTo(
                        new AvroSchema(new Schema.Parser().parse(SCHEMA_FILE)).canonicalString());

        try (KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer()) {
            deserializer.configure(registryConfigs, false);
            GenericRecord record = (GenericRecord) deserializer.deserialize(TOPIC, bytes);
            assertThat(record.get("firstName")).isEqualTo(new Utf8("John"));
            assertThat(record.get("lastName")).isEqualTo(new Utf8("Doe"));
        }
    }

    @Test
    void shouldBeUsableRightAfterConstruction() throws IOException {
        // The schema is resolved in the constructor, so configure() adds nothing the conversion
        // depends on when the raw binary serializer is used.
        converter.close();
        converter = new AvroPayloadConverter(SCHEMA_FILE, new BinaryAvroSerializer());

        byte[] bytes = converter.serialize(TOPIC, MAPPER.readTree(VALID_JSON));

        assertThat(readRawAvro(bytes).get("firstName")).isEqualTo(new Utf8("John"));
    }

    @Test
    void shouldDropUnknownFields() throws IOException {
        // Unlike JSON Schema validation and Protobuf parsing, the Avro JSON decoder ignores
        // properties not declared in the schema.
        JsonNode json =
                MAPPER.readTree(
                        "{\"firstName\":\"John\",\"lastName\":{\"string\":\"Doe\"},\"extra\":true}");

        byte[] bytes = converter.serialize(TOPIC, json);

        GenericRecord record = readRawAvro(bytes);
        assertThat(record.get("firstName")).isEqualTo(new Utf8("John"));
        assertThat(record.get("lastName")).isEqualTo(new Utf8("Doe"));
        assertThat(record.hasField("extra")).isFalse();
    }

    @Test
    void shouldReturnNullOnNullJson() {
        assertThat(converter.serialize(TOPIC, null)).isNull();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                // Missing field: schema defaults are not applied by the Avro JSON decoder.
                "{\"firstName\":\"John\"}",
                // Wrong type.
                "{\"firstName\":42,\"lastName\":{\"string\":\"Doe\"}}",
                // Union value not wrapped with the branch name.
                "{\"firstName\":\"John\",\"lastName\":\"Doe\"}"
            })
    void shouldFailOnJsonNotMatchingSchema(String text) throws IOException {
        JsonNode json = MAPPER.readTree(text);

        SerializationException e =
                assertThrows(SerializationException.class, () -> converter.serialize(TOPIC, json));
        assertThat(e).hasMessageThat().startsWith("Failed to convert value JSON to Avro record");
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"a string\"", "42", "[1,2]"})
    void shouldFailOnNonObjectJson(String text) throws IOException {
        JsonNode json = MAPPER.readTree(text);
        assertThrows(SerializationException.class, () -> converter.serialize(TOPIC, json));
    }
}
