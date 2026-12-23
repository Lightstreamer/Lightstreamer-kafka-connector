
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

package com.lightstreamer.kafka.adapters.config;

import static com.google.common.truth.Truth.assertThat;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.BOOTSTRAP_SERVERS;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.DELIVERY_TIMEOUT_MS;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.DESTINATION_MAPPING;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.IDEMPOTENCE_ENABLE;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.LINGER_MS;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.MAP_TO_TOPICS_SUFFIX;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.MAX_BLOCK_MS;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.METADATA_MAX_IDLE_MS;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.RECORD_ACKS;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.REQUEST_TIMEOUT_MS;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.RETRIES;
import static com.lightstreamer.kafka.adapters.config.PublisherConfig.SEND_CONFIRMATION_ENABLE;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.BOOL;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.FILE;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.HOST_LIST;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.NON_NEGATIVE_INT;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.NON_NEGATIVE_LONG;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.PAYLOAD_CONVERTER;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.POSITIVE_LONG;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.TEXT_LIST;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.PayloadConverterType;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfParameter;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;
import com.lightstreamer.kafka.common.config.ConfigException;
import com.lightstreamer.kafka.common.config.DestinationConfigurations;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;

class PublisherConfigTest {

    private Path avroKeySchemaFile;
    private Path avroValueSchemaFile;

    @BeforeEach
    void before() throws Exception {
        avroKeySchemaFile = Files.createTempFile("key-schema-", ".avsc");
        avroValueSchemaFile = Files.createTempFile("value-schema-", ".avsc");
    }

    @AfterEach
    void after() throws IOException {
        Files.delete(avroKeySchemaFile);
        Files.delete(avroValueSchemaFile);
    }

    @Test
    void shouldReturnConfigSpec() {
        ConfigsSpec configSpec = PublisherConfig.spec();

        ConfParameter bootStrapServers = configSpec.findParameter(BOOTSTRAP_SERVERS);
        assertThat(bootStrapServers.name()).isEqualTo(BOOTSTRAP_SERVERS);
        assertThat(bootStrapServers.required()).isTrue();
        assertThat(bootStrapServers.multiple()).isFalse();
        assertThat(bootStrapServers.mutable()).isTrue();
        assertThat(bootStrapServers.defaultValue()).isNull();
        assertThat(bootStrapServers.type()).isEqualTo(HOST_LIST);

        ConfParameter keyPayloadConverter = configSpec.findParameter(MESSAGE_KEY_PAYLOAD_CONVERTER);
        assertThat(keyPayloadConverter.name()).isEqualTo(MESSAGE_KEY_PAYLOAD_CONVERTER);
        assertThat(keyPayloadConverter.required()).isFalse();
        assertThat(keyPayloadConverter.multiple()).isFalse();
        assertThat(keyPayloadConverter.mutable()).isTrue();
        assertThat(keyPayloadConverter.defaultValue()).isEqualTo("STRING");
        assertThat(keyPayloadConverter.type()).isEqualTo(PAYLOAD_CONVERTER);

        ConfParameter keyPayloadConverterSchemaPath =
                configSpec.findParameter(PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH);
        assertThat(keyPayloadConverterSchemaPath.name())
                .isEqualTo(PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH);
        assertThat(keyPayloadConverterSchemaPath.required()).isFalse();
        assertThat(keyPayloadConverterSchemaPath.multiple()).isFalse();
        assertThat(keyPayloadConverterSchemaPath.mutable()).isTrue();
        assertThat(keyPayloadConverterSchemaPath.defaultValue()).isNull();
        assertThat(keyPayloadConverterSchemaPath.type()).isEqualTo(FILE);

        ConfParameter keyPayloadConverterSchemaRegistryEnabled =
                configSpec.findParameter(
                        PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED);
        assertThat(keyPayloadConverterSchemaRegistryEnabled.name())
                .isEqualTo(PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED);
        assertThat(keyPayloadConverterSchemaRegistryEnabled.required()).isFalse();
        assertThat(keyPayloadConverterSchemaRegistryEnabled.multiple()).isFalse();
        assertThat(keyPayloadConverterSchemaRegistryEnabled.mutable()).isTrue();
        assertThat(keyPayloadConverterSchemaRegistryEnabled.defaultValue()).isEqualTo("false");
        assertThat(keyPayloadConverterSchemaRegistryEnabled.type()).isEqualTo(BOOL);

        ConfParameter valuePayloadConverter =
                configSpec.findParameter(MESSAGE_VALUE_PAYLOAD_CONVERTER);
        assertThat(valuePayloadConverter.name()).isEqualTo(MESSAGE_VALUE_PAYLOAD_CONVERTER);
        assertThat(valuePayloadConverter.required()).isFalse();
        assertThat(valuePayloadConverter.multiple()).isFalse();
        assertThat(valuePayloadConverter.mutable()).isTrue();
        assertThat(valuePayloadConverter.defaultValue()).isEqualTo("STRING");
        assertThat(valuePayloadConverter.type()).isEqualTo(PAYLOAD_CONVERTER);

        ConfParameter valuePayloadConverterSchemaPath =
                configSpec.findParameter(
                        PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH);
        assertThat(valuePayloadConverterSchemaPath.name())
                .isEqualTo(PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH);
        assertThat(valuePayloadConverterSchemaPath.required()).isFalse();
        assertThat(valuePayloadConverterSchemaPath.multiple()).isFalse();
        assertThat(valuePayloadConverterSchemaPath.mutable()).isTrue();
        assertThat(valuePayloadConverterSchemaPath.defaultValue()).isNull();
        assertThat(valuePayloadConverterSchemaPath.type()).isEqualTo(FILE);

        ConfParameter valuePayloadConverterSchemaRegistryEnabled =
                configSpec.findParameter(
                        PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED);
        assertThat(valuePayloadConverterSchemaRegistryEnabled.name())
                .isEqualTo(PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED);
        assertThat(valuePayloadConverterSchemaRegistryEnabled.required()).isFalse();
        assertThat(valuePayloadConverterSchemaRegistryEnabled.multiple()).isFalse();
        assertThat(valuePayloadConverterSchemaRegistryEnabled.mutable()).isTrue();
        assertThat(valuePayloadConverterSchemaRegistryEnabled.defaultValue()).isEqualTo("false");
        assertThat(valuePayloadConverterSchemaRegistryEnabled.type()).isEqualTo(BOOL);

        ConfParameter mapDestinationsTo =
                configSpec.findParameter(DESTINATION_MAPPING, MAP_TO_TOPICS_SUFFIX);
        assertThat(mapDestinationsTo.name()).isEqualTo(DESTINATION_MAPPING);
        assertThat(mapDestinationsTo.required()).isTrue();
        assertThat(mapDestinationsTo.multiple()).isTrue();
        assertThat(mapDestinationsTo.mutable()).isTrue();
        assertThat(mapDestinationsTo.defaultValue()).isNull();
        assertThat(mapDestinationsTo.type()).isEqualTo(TEXT_LIST);

        ConfParameter sendConfirmationMode = configSpec.findParameter(SEND_CONFIRMATION_ENABLE);
        assertThat(sendConfirmationMode.name()).isEqualTo(SEND_CONFIRMATION_ENABLE);
        assertThat(sendConfirmationMode.required()).isFalse();
        assertThat(sendConfirmationMode.multiple()).isFalse();
        assertThat(sendConfirmationMode.mutable()).isTrue();
        assertThat(sendConfirmationMode.defaultValue()).isEqualTo("true");
        assertThat(sendConfirmationMode.type()).isEqualTo(BOOL);

        ConfParameter recordAcks = configSpec.findParameter(RECORD_ACKS);
        assertThat(recordAcks.name()).isEqualTo(RECORD_ACKS);
        assertThat(recordAcks.required()).isFalse();
        assertThat(recordAcks.multiple()).isFalse();
        assertThat(recordAcks.mutable()).isTrue();
        assertThat(recordAcks.defaultValue()).isEqualTo("all");
        assertThat(recordAcks.type()).isEqualTo(ConfType.ACKS);

        ConfParameter enableIdempotence = configSpec.findParameter(IDEMPOTENCE_ENABLE);
        assertThat(enableIdempotence.name()).isEqualTo(IDEMPOTENCE_ENABLE);
        assertThat(enableIdempotence.required()).isFalse();
        assertThat(enableIdempotence.multiple()).isFalse();
        assertThat(enableIdempotence.mutable()).isTrue();
        assertThat(enableIdempotence.defaultValue()).isEqualTo("true");
        assertThat(enableIdempotence.type()).isEqualTo(BOOL);

        ConfParameter retries = configSpec.findParameter(RETRIES);
        assertThat(retries.name()).isEqualTo(RETRIES);
        assertThat(retries.required()).isFalse();
        assertThat(retries.multiple()).isFalse();
        assertThat(retries.mutable()).isTrue();
        assertThat(retries.defaultValue()).isEqualTo(Integer.toString(Integer.MAX_VALUE));
        assertThat(retries.type()).isEqualTo(NON_NEGATIVE_INT);

        ConfParameter lingerMs = configSpec.findParameter(LINGER_MS);
        assertThat(lingerMs.name()).isEqualTo(LINGER_MS);
        assertThat(lingerMs.required()).isFalse();
        assertThat(lingerMs.multiple()).isFalse();
        assertThat(lingerMs.mutable()).isTrue();
        assertThat(lingerMs.defaultValue()).isEqualTo("0");
        assertThat(lingerMs.type()).isEqualTo(NON_NEGATIVE_LONG);

        ConfParameter deliverTimeoutMs = configSpec.findParameter(DELIVERY_TIMEOUT_MS);
        assertThat(deliverTimeoutMs.name()).isEqualTo(DELIVERY_TIMEOUT_MS);
        assertThat(deliverTimeoutMs.required()).isFalse();
        assertThat(deliverTimeoutMs.multiple()).isFalse();
        assertThat(deliverTimeoutMs.mutable()).isTrue();
        assertThat(deliverTimeoutMs.defaultValue()).isEqualTo("5000");
        assertThat(deliverTimeoutMs.type()).isEqualTo(NON_NEGATIVE_LONG);

        ConfParameter requestTimeoutMs = configSpec.findParameter(REQUEST_TIMEOUT_MS);
        assertThat(requestTimeoutMs.name()).isEqualTo(REQUEST_TIMEOUT_MS);
        assertThat(requestTimeoutMs.required()).isFalse();
        assertThat(requestTimeoutMs.multiple()).isFalse();
        assertThat(requestTimeoutMs.mutable()).isTrue();
        assertThat(requestTimeoutMs.defaultValue()).isEqualTo("2000");
        assertThat(requestTimeoutMs.type()).isEqualTo(NON_NEGATIVE_INT);

        ConfParameter authenticationEnable =
                configSpec.findParameter(PublisherConfig.AUTHENTICATION_ENABLE);
        assertThat(authenticationEnable.name()).isEqualTo(PublisherConfig.AUTHENTICATION_ENABLE);
        assertThat(authenticationEnable.required()).isFalse();
        assertThat(authenticationEnable.multiple()).isFalse();
        assertThat(authenticationEnable.mutable()).isTrue();
        assertThat(authenticationEnable.defaultValue()).isEqualTo("false");
        assertThat(authenticationEnable.type()).isEqualTo(BOOL);

        ConfParameter encryptionEnable =
                configSpec.findParameter(PublisherConfig.ENCRYPTION_ENABLE);
        assertThat(encryptionEnable.name()).isEqualTo(PublisherConfig.ENCRYPTION_ENABLE);
        assertThat(encryptionEnable.required()).isFalse();
        assertThat(encryptionEnable.multiple()).isFalse();
        assertThat(encryptionEnable.mutable()).isTrue();
        assertThat(encryptionEnable.defaultValue()).isEqualTo("false");
        assertThat(encryptionEnable.type()).isEqualTo(BOOL);

        // Hidden (undocumented) publisher config for max block time
        ConfParameter maxBlockMs = configSpec.findParameter(MAX_BLOCK_MS);
        assertThat(maxBlockMs.name()).isEqualTo(MAX_BLOCK_MS);
        assertThat(maxBlockMs.required()).isFalse();
        assertThat(maxBlockMs.multiple()).isFalse();
        assertThat(maxBlockMs.mutable()).isTrue();
        assertThat(maxBlockMs.defaultValue()).isEqualTo("100");
        assertThat(maxBlockMs.type()).isEqualTo(NON_NEGATIVE_LONG);

        // Hidden (undocumented) publisher config for metadata max idle time
        ConfParameter maxMetadataMaxIdleMs = configSpec.findParameter(METADATA_MAX_IDLE_MS);
        assertThat(maxMetadataMaxIdleMs.name()).isEqualTo(METADATA_MAX_IDLE_MS);
        assertThat(maxMetadataMaxIdleMs.required()).isFalse();
        assertThat(maxMetadataMaxIdleMs.multiple()).isFalse();
        assertThat(maxMetadataMaxIdleMs.mutable()).isTrue();
        assertThat(maxMetadataMaxIdleMs.defaultValue()).isEqualTo("3600000");
        assertThat(maxMetadataMaxIdleMs.type()).isEqualTo(POSITIVE_LONG);
    }

    @Test
    void shouldSpecifyRequiredParameters() {
        Map<String, String> params = new HashMap<>();

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter [%s]"
                                .formatted(PublisherConfig.BOOTSTRAP_SERVERS));

        params.put(PublisherConfig.BOOTSTRAP_SERVERS, "");
        ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter [%s]"
                                .formatted(PublisherConfig.BOOTSTRAP_SERVERS));

        params.put(PublisherConfig.BOOTSTRAP_SERVERS, "localhost:9092");
        ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify at least one parameter [%s.<...>.%s]"
                                .formatted(
                                        PublisherConfig.DESTINATION_MAPPING,
                                        PublisherConfig.MAP_TO_TOPICS_SUFFIX));

        params.put("publisher.map.destination.to", "test-topic");
        assertDoesNotThrow(() -> new PublisherConfig(params));
    }

    @Test
    void shouldGetDefaultMessagePayloadConverterType() {
        PublisherConfig config = new PublisherConfig(minimal());
        assertThat(config.getMessageKeyPayloadConverter())
                .isEqualTo(ConfigTypes.PayloadConverterType.STRING);
        assertThat(config.getMessageValuePayloadConverter())
                .isEqualTo(ConfigTypes.PayloadConverterType.STRING);

        assertThat(config.isSchemaRegistryEnabled()).isFalse();
        assertThat(config.isSchemaRegistryEnabled(false)).isFalse();
        assertThat(config.isSchemaRegistryEnabled(true)).isFalse();
        assertThat(config.hasSchemaPath(true)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "AVRO",
                "PROTOBUF",
                "STRING",
                "JSON",
                "INTEGER",
                "SHORT",
                "FLOAT",
                "LONG",
                "UUID",
                "DOUBLE",
                "BOOLEAN",
                "BYTES",
                "BYTE_ARRAY",
                "BYTE_BUFFER"
            })
    void shouldGetKeyMessagePayloadConverterType(String converterType) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER, converterType);
        params.put(PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER, converterType);
        if (converterType.equals("AVRO") || converterType.equals("PROTOBUF")) {
            // Validation only checks that the file exists, so any file works here.
            params.put(
                    PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH,
                    avroKeySchemaFile.toAbsolutePath().toString());
            params.put(
                    PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH,
                    avroValueSchemaFile.toAbsolutePath().toString());
        }
        if (converterType.equals("PROTOBUF")) {
            params.put(PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE, "Key");
            params.put(
                    PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE, "Value");
        }
        PublisherConfig config = new PublisherConfig(params);
        assertThat(config.getMessageKeyPayloadConverter())
                .isEqualTo(PayloadConverterType.valueOf(converterType));
        assertThat(config.getMessageValuePayloadConverter())
                .isEqualTo(PayloadConverterType.valueOf(converterType));
        if (converterType.equals("PROTOBUF")) {
            assertThat(config.getProtobufMessageType(true)).isEqualTo("Key");
            assertThat(config.getProtobufMessageType(false)).isEqualTo("Value");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldFailDueToMissingProtobufMessageType(boolean isKey) {
        String schemaPathKey =
                isKey
                        ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                        : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH;
        Map<String, String> params = minimal();
        params.put(
                isKey ? MESSAGE_KEY_PAYLOAD_CONVERTER : MESSAGE_VALUE_PAYLOAD_CONVERTER,
                "PROTOBUF");
        params.put(schemaPathKey, avroKeySchemaFile.toAbsolutePath().toString());

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Parameter [%s] is required if [%s] is set"
                                .formatted(
                                        isKey
                                                ? PublisherConfig
                                                        .MESSAGE_KEY_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE
                                                : PublisherConfig
                                                        .MESSAGE_VALUE_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE,
                                        schemaPathKey));
    }

    @ParameterizedTest
    @CsvSource(
            useHeadersInDisplayName = true,
            delimiter = '|',
            textBlock =
                    """
                IS_KEY | TYPE
                true   | STRING
                true   | INTEGER
                true   | BYTES
                false  | STRING
                false  | UUID
                false  | BOOLEAN
                    """)
    void shouldFailDueToSchemaPathForNonSchemaBasedPayloadConverter(boolean isKey, String type) {
        // The schema registry flag cannot be exercised here yet: enabling it requires the
        // publisher-level Schema Registry parameters, which are not part of the spec so far.
        String schemaPathKey =
                isKey
                        ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                        : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH;
        String registryKey =
                isKey
                        ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED
                        : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED;

        Map<String, String> params = minimal();
        params.put(isKey ? MESSAGE_KEY_PAYLOAD_CONVERTER : MESSAGE_VALUE_PAYLOAD_CONVERTER, type);
        // Use an existing file so that the spec-level file check does not trigger first.
        params.put(schemaPathKey, avroKeySchemaFile.toAbsolutePath().toString());

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Schema settings are not applicable to payload converter type [%s] of the message %s: parameters [%s] and [%s] are supported only for AVRO, JSON and PROTOBUF"
                                .formatted(
                                        type, isKey ? "key" : "value", schemaPathKey, registryKey));
    }

    @ParameterizedTest
    @CsvSource({"true, AVRO", "false, AVRO", "true, PROTOBUF", "false, PROTOBUF"})
    void shouldFailDueToMissingSchemaPath(boolean isKey, String type) {
        Map<String, String> params = minimal();
        params.put(isKey ? MESSAGE_KEY_PAYLOAD_CONVERTER : MESSAGE_VALUE_PAYLOAD_CONVERTER, type);

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter [%s]: a local schema file is mandatory for the %s payload converter"
                                .formatted(
                                        isKey
                                                ? PublisherConfig
                                                        .MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                                                : PublisherConfig
                                                        .MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH,
                                        type));
    }

    @Test
    void shouldAcceptJsonWithoutSchemaSettings() {
        Map<String, String> params = minimal();
        params.put(MESSAGE_KEY_PAYLOAD_CONVERTER, "JSON");
        params.put(MESSAGE_VALUE_PAYLOAD_CONVERTER, "JSON");
        assertDoesNotThrow(() -> new PublisherConfig(params));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Disabled(
            "Enabling the registry flag currently fails earlier on the missing [publisher.schema.registry.url]; enable once the publisher spec includes the Schema Registry parameters")
    void shouldFailDueToJsonSchemaRegistryWithoutSchemaPath(boolean isKey) {
        String schemaPathKey =
                isKey
                        ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                        : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH;
        String registryKey =
                isKey
                        ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED
                        : PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED;

        Map<String, String> params = minimal();
        params.put(isKey ? MESSAGE_KEY_PAYLOAD_CONVERTER : MESSAGE_VALUE_PAYLOAD_CONVERTER, "JSON");
        params.put(registryKey, "true");

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Parameter [%s] requires [%s] for payload converter type [JSON]: without a local schema, an empty schema would be registered"
                                .formatted(registryKey, schemaPathKey));
    }

    @ParameterizedTest
    @ValueSource(strings = {"INVALID"})
    @NullAndEmptySource
    void shouldFailDueToInvalidMessageKeyPayloadConverterTypes(String invalidType) {
        Map<String, String> keys =
                Map.of(
                        PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER,
                        "[publisher.message.key.payload.converter.type]",
                        PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER,
                        "[publisher.message.value.payload.converter.type]");

        for (Map.Entry<String, String> entry : keys.entrySet()) {
            Map<String, String> params = minimal();
            params.put(entry.getKey(), invalidType);
            ConfigException ce =
                    assertThrows(ConfigException.class, () -> new PublisherConfig(params));
            assertThat(ce.getMessage())
                    .isEqualTo("Specify a valid value for parameter " + entry.getValue());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"INVALID"})
    @NullAndEmptySource
    void shouldFailDueToInvalidMessageValuePayloadConverterType(String converterType) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.MESSAGE_VALUE_PAYLOAD_CONVERTER, converterType);
        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce.getMessage())
                .isEqualTo(
                        "Specify a valid value for parameter [publisher.message.value.payload.converter.type]");
    }

    @Test
    void shouldGetDestinationMappingWithOneTopic() {
        Map<String, String> params = minimal();
        PublisherConfig config = new PublisherConfig(params);
        DestinationConfigurations destinationMapping = config.getDestinationConfigurations();

        assertThat(destinationMapping.size()).isEqualTo(1);
        assertThat(destinationMapping.lookupTopics("destination")).containsExactly("test-topic");
    }

    @Test
    void shouldGetDestinationMappingWithMoreTopics() {
        Map<String, String> params = minimal();
        params.put("publisher.map.destination.to", "test-topic1,test-topic2");
        PublisherConfig config = new PublisherConfig(params);
        DestinationConfigurations destinationMapping = config.getDestinationConfigurations();
        assertThat(destinationMapping.size()).isEqualTo(1);
        assertThat(destinationMapping.lookupTopics("destination"))
                .containsExactly("test-topic1", "test-topic2");
    }

    @Test
    void shouldGetMoreDestinationMappings() {
        Map<String, String> params = minimal();
        params.put("publisher.map.destination.to", "test-topic1,test-topic2");
        params.put("publisher.map.anotherDestination.to", "test-topic3");
        PublisherConfig config = new PublisherConfig(params);
        DestinationConfigurations destinationMapping = config.getDestinationConfigurations();
        assertThat(destinationMapping.size()).isEqualTo(2);
        assertThat(destinationMapping.lookupTopics("destination"))
                .containsExactly("test-topic1", "test-topic2");
        assertThat(destinationMapping.lookupTopics("anotherDestination"))
                .containsExactly("test-topic3");
    }

    @Test
    void shouldRetrieveBaseProducerProperties() {
        PublisherConfig config = new PublisherConfig(minimal());
        assertThat(config.producerConfigs())
                .containsExactly(
                        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                        ProducerConfig.MAX_BLOCK_MS_CONFIG, "100",
                        ProducerConfig.ACKS_CONFIG, "all",
                        ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true",
                        ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE),
                        ProducerConfig.LINGER_MS_CONFIG, "0",
                        ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "2000",
                        ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "5000",
                        ProducerConfig.METADATA_MAX_IDLE_CONFIG, "3600000",
                        CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "PLAINTEXT");
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "1", "all", "-1"})
    void shouldGetOverriddenProducerAcks(String acks) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.RECORD_ACKS, acks);
        params.put(PublisherConfig.IDEMPOTENCE_ENABLE, "false");

        PublisherConfig config = new PublisherConfig(params);
        assertThat(config.producerConfigs()).containsEntry(ProducerConfig.ACKS_CONFIG, acks);
    }

    @ParameterizedTest
    @ValueSource(strings = {"INVALID", "-2", "2"})
    @NullAndEmptySource
    void shouldFailDueToInvalidProducerAcks(String acks) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.RECORD_ACKS, acks);

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter [%s]"
                                .formatted(PublisherConfig.RECORD_ACKS));
    }

    @Test
    void shouldGetOverriddenEnableIdempotence() {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.IDEMPOTENCE_ENABLE, "false");

        PublisherConfig config = new PublisherConfig(params);
        assertThat(config.producerConfigs())
                .containsEntry(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
    }

    @Test
    void shouldGetEnabledIdempotenceWithCompatibleAcks() {
        Map<String, String> params = minimal();

        String[] acks = {"-1", "all"};
        for (String ack : acks) {
            params.put(PublisherConfig.RECORD_ACKS, ack);
            assertDoesNotThrow(() -> new PublisherConfig(params));
        }

        String[] notAllowedAcks = {"0", "1"};
        for (String ack : notAllowedAcks) {
            params.put(PublisherConfig.RECORD_ACKS, ack);
            ConfigException ce =
                    assertThrows(ConfigException.class, () -> new PublisherConfig(params));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Parameter [%s] set to true is not compatible with parameter [%s] set to %s"
                                    .formatted(
                                            PublisherConfig.IDEMPOTENCE_ENABLE,
                                            PublisherConfig.RECORD_ACKS,
                                            ack));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"invalid"})
    @NullAndEmptySource
    void shouldFailDueToInvalidEnableIdempotence(String invalidValue) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.IDEMPOTENCE_ENABLE, invalidValue);

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter [%s]"
                                .formatted(PublisherConfig.IDEMPOTENCE_ENABLE));
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "5"})
    void shouldGetOverriddenProducerRetries(String retries) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.IDEMPOTENCE_ENABLE, "false");
        params.put(PublisherConfig.RETRIES, retries);

        PublisherConfig config = new PublisherConfig(params);
        assertThat(config.producerConfigs()).containsEntry(ProducerConfig.RETRIES_CONFIG, retries);
    }

    @ParameterizedTest
    @ValueSource(strings = {"INVALID", "-1"})
    @NullAndEmptySource
    void shouldFailDueToInvalidProducerRetries(String invalidValue) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.RETRIES, invalidValue);

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter [%s]"
                                .formatted(PublisherConfig.RETRIES));
    }

    @Test
    void shouldFailDueToEnabledIdempotenceWithZeroRetries() {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.IDEMPOTENCE_ENABLE, "true");
        params.put(PublisherConfig.RETRIES, "0");

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Parameter [%s] set to true is not compatible with parameter [%s] set to 0"
                                .formatted(
                                        PublisherConfig.IDEMPOTENCE_ENABLE,
                                        PublisherConfig.RETRIES));
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "50"})
    void shouldGetOverriddenLinger(String linger) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.LINGER_MS, linger);

        PublisherConfig config = new PublisherConfig(params);
        assertThat(config.producerConfigs()).containsEntry(ProducerConfig.LINGER_MS_CONFIG, linger);
    }

    @ParameterizedTest
    @ValueSource(strings = {"INVALID", "-1"})
    @NullAndEmptySource
    void shouldFailDueToInvalidProducerLinger(String invalidValue) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.LINGER_MS, invalidValue);

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter [%s]"
                                .formatted(PublisherConfig.LINGER_MS));
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "50"})
    void shouldGetOverriddenDeliveryTimeout(String deliveryTimeout) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.DELIVERY_TIMEOUT_MS, deliveryTimeout);
        params.put(PublisherConfig.REQUEST_TIMEOUT_MS, "0");
        params.put(PublisherConfig.LINGER_MS, "0");

        PublisherConfig config = new PublisherConfig(params);
        assertThat(config.producerConfigs())
                .containsEntry(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryTimeout);
    }

    @ParameterizedTest
    @ValueSource(strings = {"INVALID", "-1"})
    @NullAndEmptySource
    void shouldFailDueToInvalidProducerDeliveryTimeout(String invalidValue) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.DELIVERY_TIMEOUT_MS, invalidValue);

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter [%s]"
                                .formatted(PublisherConfig.DELIVERY_TIMEOUT_MS));
    }

    @Test
    void shouldFailDueToProducerDeliverTimeoutLessThanLingerPlusRequest() {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.DELIVERY_TIMEOUT_MS, "100");
        params.put(PublisherConfig.REQUEST_TIMEOUT_MS, "50");
        params.put(PublisherConfig.LINGER_MS, "60");

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Parameter [%s] must be at least the sum of [%s] and [%s]"
                                .formatted(
                                        PublisherConfig.DELIVERY_TIMEOUT_MS,
                                        PublisherConfig.LINGER_MS,
                                        PublisherConfig.REQUEST_TIMEOUT_MS));
    }

    @Test
    void shouldAcceptDeliveryTimeoutEqualToLingerPlusRequest() {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.DELIVERY_TIMEOUT_MS, "110");
        params.put(PublisherConfig.REQUEST_TIMEOUT_MS, "50");
        params.put(PublisherConfig.LINGER_MS, "60");

        PublisherConfig config = new PublisherConfig(params);
        assertThat(config.producerConfigs())
                .containsEntry(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "110");
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "50"})
    void shouldGetOverriddenRequestTimeout(String requestTimeout) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.REQUEST_TIMEOUT_MS, requestTimeout);

        PublisherConfig config = new PublisherConfig(params);
        assertThat(config.producerConfigs())
                .containsEntry(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, requestTimeout);
    }

    @ParameterizedTest
    @ValueSource(strings = {"INVALID", "-1"})
    @NullAndEmptySource
    void shouldFailDueToInvalidRequestTimeout(String invalidValue) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.REQUEST_TIMEOUT_MS, invalidValue);

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter [%s]"
                                .formatted(PublisherConfig.REQUEST_TIMEOUT_MS));
    }

    @Test
    void shouldGetDefaultSendConfirmationMode() {
        PublisherConfig config = new PublisherConfig(minimal());
        assertThat(config.isSendConfirmationEnable()).isTrue();
    }

    static Stream<Arguments> sendConfirmationModes() {
        return Stream.of(
                Arguments.of(true, "0"),
                Arguments.of(true, "1"),
                Arguments.of(true, "-1"),
                Arguments.of(true, "all"),
                Arguments.of(false, "0"),
                Arguments.of(false, "1"),
                Arguments.of(false, "-1"),
                Arguments.of(false, "all"));
    }

    @ParameterizedTest
    @MethodSource("sendConfirmationModes")
    void shouldGetSendConfirmationMode(boolean mode, String acksString) {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.IDEMPOTENCE_ENABLE, "false");
        params.put(PublisherConfig.RECORD_ACKS, acksString);
        params.put(PublisherConfig.SEND_CONFIRMATION_ENABLE, Boolean.toString(mode));

        PublisherConfig config = new PublisherConfig(params);
        assertThat(config.isSendConfirmationEnable()).isEqualTo(mode);
    }

    @Test
    void shouldFailDueToInvalidSendConfirmationMode() {
        Map<String, String> params = minimal();
        params.put(PublisherConfig.SEND_CONFIRMATION_ENABLE, "INVALID_MODE");

        ConfigException ce = assertThrows(ConfigException.class, () -> new PublisherConfig(params));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter [%s]"
                                .formatted(PublisherConfig.SEND_CONFIRMATION_ENABLE));
    }

    @Test
    void shouldNotAccessEncryptionSettings() {
        PublisherConfig config = new PublisherConfig(minimal());
        EncryptionConfig encryptionConfig = config.encryptionConfig();
        assertThat(encryptionConfig.isEnabled()).isFalse();
    }

    @Test
    void shouldSpecifyEncryptionParametersWhenRequired() {
        Map<String, String> updatedConfig = minimal();
        updatedConfig.put(PublisherConfig.ENCRYPTION_ENABLE, "true");

        updatedConfig.put(PublisherConfig.ns(EncryptionConfigs.TRUSTSTORE_PATH), "");
        ConfigException ce =
                assertThrows(ConfigException.class, () -> new PublisherConfig(updatedConfig));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter [publisher.encryption.truststore.path]");

        updatedConfig.put(PublisherConfig.ns(EncryptionConfigs.TRUSTSTORE_PATH), "aFile");
        ce = assertThrows(ConfigException.class, () -> new PublisherConfig(updatedConfig));
        // assertThat(ce)
        //         .hasMessageThat()
        //         .isEqualTo(
        //                 "Not found file ["
        //                         + adapterDir.toString()
        //                         + "/aFile] specified in [encryption.truststore.path]");

        System.out.println("Setting truststore path to: ");
        // updatedConfig.put(
        //         EncryptionConfigs.TRUSTSTORE_PATH, trustStoreFile.getFileName().toString());
    }

    private Map<String, String> minimal() {
        Map<String, String> params = new HashMap<>();
        params.put(PublisherConfig.BOOTSTRAP_SERVERS, "localhost:9092");
        params.put("publisher.map.destination.to", "test-topic");
        return params;
    }
}
