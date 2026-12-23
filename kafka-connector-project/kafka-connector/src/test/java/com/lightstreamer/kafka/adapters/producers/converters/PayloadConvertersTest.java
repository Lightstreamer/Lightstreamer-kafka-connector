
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

import com.lightstreamer.kafka.adapters.config.PublisherConfig;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.AvroPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.BooleanPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.DefaultPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.DoublePayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.FloatPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.IntegerPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.JsonPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.LocalSchemaJsonPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.LongPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.ProtobufPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.SchemaRegistryJsonPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.ShortPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.StringPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.UUIDPayloadConverter;
import com.lightstreamer.kafka.adapters.pub.messages.converters.PayloadConverter;
import com.lightstreamer.kafka.test_utils.PublisherMocks.FakePayloadConverter;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.stream.Stream;

class PayloadConvertersTest {

    private static final String AVRO_SCHEMA_FILE = "src/test/resources/test_schema.avsc";
    private static final String JSON_SCHEMA_FILE = "src/test/resources/test_schema.json";
    private static final String PROTOBUF_DESCRIPTOR_FILE = "src/test/resources/person.proto.desc";

    static Stream<Arguments> supportedTypes() {
        return Stream.of(
                Arguments.of("STRING", StringPayloadConverter.class),
                Arguments.of("INTEGER", IntegerPayloadConverter.class),
                Arguments.of("BOOLEAN", BooleanPayloadConverter.class),
                Arguments.of("DOUBLE", DoublePayloadConverter.class),
                Arguments.of("FLOAT", FloatPayloadConverter.class),
                Arguments.of("LONG", LongPayloadConverter.class),
                Arguments.of("SHORT", ShortPayloadConverter.class),
                Arguments.of("UUID", UUIDPayloadConverter.class));
    }

    @ParameterizedTest
    @MethodSource("supportedTypes")
    void shouldLookupConverter(String type, Class<?> expectedPayloadConverter) {
        for (boolean isKey : new boolean[] {true, false}) {
            PublisherConfig config =
                    PublisherConfig.defaultConfig(
                            isKey
                                    ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER
                                    : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER,
                            type);
            PayloadConverter converter =
                    PayloadConverters.create(config, FakePayloadConverter::new, isKey);
            assertThat(converter).isInstanceOf(expectedPayloadConverter);
            assertThat(((DefaultPayloadConverter<?>) converter).isKey()).isEqualTo(isKey);
        }

        for (boolean isKey : new boolean[] {true, false}) {
            PublisherConfig config =
                    PublisherConfig.defaultConfig(
                            isKey
                                    ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER
                                    : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER,
                            "PROVIDED");
            PayloadConverter converter =
                    PayloadConverters.create(config, FakePayloadConverter::new, isKey);
            assertThat(converter).isInstanceOf(FakePayloadConverter.class);
            assertThat(((FakePayloadConverter) converter).isKey()).isEqualTo(isKey);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupAvroConverterWithLocalSchema(boolean isKey) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        isKey
                                ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER
                                : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER,
                        "AVRO",
                        isKey
                                ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                                : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH,
                        AVRO_SCHEMA_FILE);
        PayloadConverter converter =
                PayloadConverters.create(config, FakePayloadConverter::new, isKey);
        assertThat(converter).isInstanceOf(AvroPayloadConverter.class);
        assertThat(((DefaultPayloadConverter<?>) converter).isKey()).isEqualTo(isKey);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupJsonConverterWithoutSchema(boolean isKey) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        isKey
                                ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER
                                : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER,
                        "JSON");
        PayloadConverter converter =
                PayloadConverters.create(config, FakePayloadConverter::new, isKey);
        assertThat(converter).isInstanceOf(JsonPayloadConverter.class);
        assertThat(converter).isNotInstanceOf(LocalSchemaJsonPayloadConverter.class);
        assertThat(((DefaultPayloadConverter<?>) converter).isKey()).isEqualTo(isKey);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupJsonConverterWithLocalSchema(boolean isKey) {
        // The Schema Registry variant cannot be looked up yet: enabling the registry flag requires
        // the publisher-level Schema Registry parameters, which are not part of the spec so far.
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        isKey
                                ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER
                                : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER,
                        "JSON",
                        isKey
                                ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                                : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH,
                        JSON_SCHEMA_FILE);
        PayloadConverter converter =
                PayloadConverters.create(config, FakePayloadConverter::new, isKey);
        assertThat(converter).isInstanceOf(LocalSchemaJsonPayloadConverter.class);
        assertThat(converter).isNotInstanceOf(SchemaRegistryJsonPayloadConverter.class);
        assertThat(((DefaultPayloadConverter<?>) converter).isKey()).isEqualTo(isKey);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupProtobufConverterWithLocalSchema(boolean isKey) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        isKey
                                ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER
                                : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER,
                        "PROTOBUF",
                        isKey
                                ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                                : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH,
                        PROTOBUF_DESCRIPTOR_FILE,
                        isKey
                                ? PublisherConfig
                                        .MESSAGE_KEY_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE
                                : PublisherConfig
                                        .MESSAGE_VALUE_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE,
                        "Person");
        PayloadConverter converter =
                PayloadConverters.create(config, FakePayloadConverter::new, isKey);
        assertThat(converter).isInstanceOf(ProtobufPayloadConverter.class);
        assertThat(((DefaultPayloadConverter<?>) converter).isKey()).isEqualTo(isKey);
    }

    @ParameterizedTest
    @ValueSource(strings = {"BYTES", "BYTE_ARRAY", "BYTE_BUFFER"})
    void shouldFailDueToUnsupportedType(String type) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER, type);
        IllegalArgumentException e =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> PayloadConverters.create(config, FakePayloadConverter::new, false));
        assertThat(e)
                .hasMessageThat()
                .isEqualTo("Unsupported payload converter type for publishing: " + type);
    }
}
