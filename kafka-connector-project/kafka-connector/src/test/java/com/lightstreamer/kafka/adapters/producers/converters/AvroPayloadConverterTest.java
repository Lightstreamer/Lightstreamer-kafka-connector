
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
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.AvroPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.BinaryAvroSerializer;
import com.lightstreamer.kafka.common.config.ConfigException;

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
        // Avro JSON encoding requires union-typed fields to be wrapped with the branch name.
        JsonNode json =
                MAPPER.readTree("{\"firstName\":\"John\",\"lastName\":{\"string\":\"Doe\"}}");

        byte[] bytes = converter.serialize("topic", json);

        Schema schema = new Schema.Parser().parse(SCHEMA_FILE);
        GenericRecord record =
                new GenericDatumReader<GenericRecord>(schema)
                        .read(null, DecoderFactory.get().binaryDecoder(bytes, null));
        assertThat(record.get("firstName")).isEqualTo(new Utf8("John"));
        assertThat(record.get("lastName")).isEqualTo(new Utf8("Doe"));
    }

    @Test
    void shouldReturnNullOnNullJson() {
        assertThat(converter.serialize("topic", null)).isNull();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "\"a string\"",
                "42",
                "{\"firstName\":\"John\"}",
                "{\"firstName\":42,\"lastName\":{\"string\":\"Doe\"}}"
            })
    void shouldFailOnJsonNotMatchingSchema(String text) throws IOException {
        JsonNode json = MAPPER.readTree(text);
        assertThrows(SerializationException.class, () -> converter.serialize("topic", json));
    }
}
