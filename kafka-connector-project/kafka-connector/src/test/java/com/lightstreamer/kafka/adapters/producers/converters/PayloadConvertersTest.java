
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
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.namespaced;

import static org.junit.jupiter.api.Assertions.assertThrows;

import com.lightstreamer.kafka.adapters.config.PublisherConfig;
import com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs;
import com.lightstreamer.kafka.adapters.producers.converters.AvroPayloadConverters.AvroPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.AvroPayloadConverters.BinaryAvroSerializer;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.LocalSchemaJsonPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.PlainJsonPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.JsonPayloadConverters.SchemaRegistryJsonPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.ProtobufPayloadConverters.BinaryProtobufSerializer;
import com.lightstreamer.kafka.adapters.producers.converters.ProtobufPayloadConverters.ProtobufPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.ScalarPayloadConverters.BooleanPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.ScalarPayloadConverters.DoublePayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.ScalarPayloadConverters.FloatPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.ScalarPayloadConverters.IntegerPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.ScalarPayloadConverters.LongPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.ScalarPayloadConverters.ShortPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.ScalarPayloadConverters.StringPayloadConverter;
import com.lightstreamer.kafka.adapters.producers.converters.ScalarPayloadConverters.UUIDPayloadConverter;
import com.lightstreamer.kafka.adapters.pub.messages.converters.PayloadConverter;
import com.lightstreamer.kafka.test_utils.PublisherMocks.FakePayloadConverter;

import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;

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
                    PublisherConfig.defaultConfig(resolvePayloadConverter(isKey), type);
            PayloadConverter converter =
                    PayloadConverters.create(config, FakePayloadConverter::new, isKey);
            assertThat(converter).isInstanceOf(expectedPayloadConverter);
            assertThat(((KeyValueConverter) converter).isKeyConverter()).isEqualTo(isKey);
        }

        for (boolean isKey : new boolean[] {true, false}) {
            PublisherConfig config =
                    PublisherConfig.defaultConfig(resolvePayloadConverter(isKey), "PROVIDED");
            PayloadConverter converter =
                    PayloadConverters.create(config, FakePayloadConverter::new, isKey);
            assertThat(converter).isInstanceOf(FakePayloadConverter.class);
            assertThat(((FakePayloadConverter) converter).isKeyConverter()).isEqualTo(isKey);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupAvroConverterWithLocalSchema(boolean isKey) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        resolvePayloadConverter(isKey),
                        "AVRO",
                        resolveSchemaPath(isKey),
                        AVRO_SCHEMA_FILE);
        PayloadConverter converter =
                PayloadConverters.create(config, FakePayloadConverter::new, isKey);
        assertThat(converter).isInstanceOf(AvroPayloadConverter.class);
        assertThat(((KeyValueConverter) converter).isKeyConverter()).isEqualTo(isKey);
        AvroPayloadConverter avroConverter = (AvroPayloadConverter) converter;
        assertThat(avroConverter.innerSerializer()).isInstanceOf(BinaryAvroSerializer.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupAvroConverterWithLocalSchemaAndRegistry(boolean isKey) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        resolvePayloadConverter(isKey),
                        "AVRO",
                        resolveSchemaPath(isKey),
                        AVRO_SCHEMA_FILE,
                        resolveSchemaRegistry(isKey),
                        "true",
                        namespaced("publisher", SchemaRegistryConfigs.URL),
                        "http://localhost:8081");
        PayloadConverter converter =
                PayloadConverters.create(config, FakePayloadConverter::new, isKey);
        assertThat(converter).isInstanceOf(AvroPayloadConverter.class);
        AvroPayloadConverter avroConverter = (AvroPayloadConverter) converter;
        assertThat(avroConverter.isKeyConverter()).isEqualTo(isKey);
        assertThat(avroConverter.innerSerializer())
                .isInstanceOf(io.confluent.kafka.serializers.KafkaAvroSerializer.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupJsonConverterWithoutSchema(boolean isKey) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(resolvePayloadConverter(isKey), "JSON");
        PayloadConverter converter =
                PayloadConverters.create(config, FakePayloadConverter::new, isKey);
        assertThat(converter).isInstanceOf(PlainJsonPayloadConverter.class);
        assertThat(((KeyValueConverter) converter).isKeyConverter()).isEqualTo(isKey);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupJsonConverterWithLocalSchema(boolean isKey) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        resolvePayloadConverter(isKey),
                        "JSON",
                        resolveSchemaPath(isKey),
                        JSON_SCHEMA_FILE);
        PayloadConverter converter =
                PayloadConverters.create(config, FakePayloadConverter::new, isKey);
        assertThat(converter).isInstanceOf(LocalSchemaJsonPayloadConverter.class);
        assertThat(converter).isNotInstanceOf(SchemaRegistryJsonPayloadConverter.class);
        assertThat(((KeyValueConverter) converter).isKeyConverter()).isEqualTo(isKey);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupSchemaRegistryJsonConverterWhenRegistryEnabled(boolean isKey) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        resolvePayloadConverter(isKey),
                        "JSON",
                        resolveSchemaPath(isKey),
                        JSON_SCHEMA_FILE,
                        resolveSchemaRegistry(isKey),
                        "true",
                        namespaced("publisher", SchemaRegistryConfigs.URL),
                        "https://localhost:8081");
        PayloadConverter converter =
                PayloadConverters.create(config, FakePayloadConverter::new, isKey);
        assertThat(converter).isInstanceOf(SchemaRegistryJsonPayloadConverter.class);
        assertThat(((KeyValueConverter) converter).isKeyConverter()).isEqualTo(isKey);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupProtobufConverterWithLocalSchema(boolean isKey) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        resolvePayloadConverter(isKey),
                        "PROTOBUF",
                        resolveSchemaPath(isKey),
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
        ProtobufPayloadConverter protobufConverter = (ProtobufPayloadConverter) converter;
        assertThat(protobufConverter.isKeyConverter()).isEqualTo(isKey);
        assertThat(protobufConverter.innerSerializer())
                .isInstanceOf(BinaryProtobufSerializer.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldLookupProtobufConverterWithKafkaProtobufSerializerWhenRegistryEnabled(
            boolean isKey) {
        PublisherConfig config =
                PublisherConfig.defaultConfig(
                        resolvePayloadConverter(isKey),
                        "PROTOBUF",
                        resolveSchemaPath(isKey),
                        PROTOBUF_DESCRIPTOR_FILE,
                        isKey
                                ? PublisherConfig
                                        .MESSAGE_KEY_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE
                                : PublisherConfig
                                        .MESSAGE_VALUE_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE,
                        "Person",
                        resolveSchemaRegistry(isKey),
                        "true",
                        namespaced("publisher", SchemaRegistryConfigs.URL),
                        "https://localhost:8081");
        PayloadConverter converter =
                PayloadConverters.create(config, FakePayloadConverter::new, isKey);
        assertThat(converter).isInstanceOf(ProtobufPayloadConverter.class);
        ProtobufPayloadConverter protobufConverter = (ProtobufPayloadConverter) converter;
        assertThat(protobufConverter.isKeyConverter()).isEqualTo(isKey);
        assertThat(protobufConverter.innerSerializer()).isInstanceOf(KafkaProtobufSerializer.class);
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

    private String resolveSchemaRegistry(boolean isKey) {
        return isKey
                ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED
                : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED;
    }

    private String resolveSchemaPath(boolean isKey) {
        return isKey
                ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH;
    }

    private String resolvePayloadConverter(boolean isKey) {
        return isKey
                ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER
                : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER;
    }
}
