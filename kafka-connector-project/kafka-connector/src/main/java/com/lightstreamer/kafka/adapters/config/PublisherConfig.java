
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

import static com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.PayloadConverterType.STRING;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.ACKS;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.BOOL;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.HOST_LIST;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.NON_NEGATIVE_INT;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.NON_NEGATIVE_LONG;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.PAYLOAD_CONVERTER;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.POSITIVE_LONG;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.TEXT;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.TEXT_LIST;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.DefaultHolder.defaultValue;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.namespaced;

import com.google.common.annotations.VisibleForTesting;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.PayloadConverterType;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.EnablingKey;
import com.lightstreamer.kafka.common.config.ConfigException;
import com.lightstreamer.kafka.common.config.DestinationConfigurations;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.utils.Utils;

import java.io.File;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

public final class PublisherConfig extends AbstractConfig
        implements WithAuthentication, WithEncryption, WithSchemaRegistry {

    public static final String BOOTSTRAP_SERVERS = ns("bootstrap.servers");

    public static final String MESSAGE_KEY_PAYLOAD_CONVERTER =
            ns("message.key.payload.converter.type");
    public static final String MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH =
            ns("message.key.payload.converter.schema.path");
    public static final String MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED =
            ns("message.key.payload.converter.schema.registry.enabled");
    public static final String MESSAGE_KEY_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE =
            ns("message.key.payload.converter.protobuf.message.type");

    public static final String MESSAGE_VALUE_PAYLOAD_CONVERTER =
            ns("message.value.payload.converter.type");
    public static final String MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH =
            ns("message.value.payload.converter.schema.path");
    public static final String MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED =
            ns("message.value.payload.converter.schema.registry.enabled");
    public static final String MESSAGE_VALUE_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE =
            ns("message.value.payload.converter.protobuf.message.type");

    public static final String DESTINATION_MAPPING = ns("map");
    public static final String MAP_TO_TOPICS_SUFFIX = "to";
    public static final String SEND_CONFIRMATION_ENABLE = ns("send.confirmation.enable");
    public static final String RECORD_ACKS = ns("acks");
    public static final String IDEMPOTENCE_ENABLE = ns("idempotence.enable");
    public static final String RETRIES = ns("retries");
    public static final String LINGER_MS = ns("linger.ms");
    public static final String DELIVERY_TIMEOUT_MS = ns("delivery.timeout.ms");
    public static final String REQUEST_TIMEOUT_MS = ns("request.timeout.ms");

    public static final String AUTHENTICATION_ENABLE = ns(CommonConfigs.AUTHENTICATION_ENABLE);
    public static final String ENCRYPTION_ENABLE = ns(CommonConfigs.ENCRYPTION_ENABLE);

    // Hidden (undocumented) publisher config
    public static final String MAX_BLOCK_MS = ns("max.block.ms");
    public static final String METADATA_MAX_IDLE_MS = ns("metadata.max.idle.ms");

    private static final String NAME_SPACE = "publisher";

    static String ns(String key) {
        return namespaced(NAME_SPACE, key);
    }

    static ConfigsSpec spec() {
        return new ConfigsSpec("publisher")
                .add(BOOTSTRAP_SERVERS, true, false, HOST_LIST)
                .add(
                        MESSAGE_KEY_PAYLOAD_CONVERTER,
                        false,
                        false,
                        PAYLOAD_CONVERTER,
                        defaultValue(STRING.toString()))
                .add(
                        MESSAGE_VALUE_PAYLOAD_CONVERTER,
                        false,
                        false,
                        PAYLOAD_CONVERTER,
                        defaultValue(STRING.toString()))
                .add(MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH, false, false, ConfType.FILE)
                .add(
                        MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED,
                        false,
                        false,
                        BOOL,
                        defaultValue("false"))
                .add(MESSAGE_KEY_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE, false, false, TEXT)
                .add(MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH, false, false, ConfType.FILE)
                .add(
                        MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED,
                        false,
                        false,
                        BOOL,
                        defaultValue("false"))
                .add(MESSAGE_VALUE_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE, false, false, TEXT)
                .add(DESTINATION_MAPPING, true, true, MAP_TO_TOPICS_SUFFIX, TEXT_LIST)
                .add(SEND_CONFIRMATION_ENABLE, false, false, BOOL, defaultValue("true"))
                .add(RECORD_ACKS, false, false, ACKS, defaultValue("all"))
                .add(IDEMPOTENCE_ENABLE, false, false, BOOL, defaultValue("true"))
                .add(
                        RETRIES,
                        false,
                        false,
                        NON_NEGATIVE_INT,
                        defaultValue(Integer.toString(Integer.MAX_VALUE)))
                .add(LINGER_MS, false, false, NON_NEGATIVE_LONG, defaultValue("0"))
                .add(DELIVERY_TIMEOUT_MS, false, false, NON_NEGATIVE_LONG, defaultValue("5000"))
                .add(REQUEST_TIMEOUT_MS, false, false, NON_NEGATIVE_INT, defaultValue("2000"))
                .add(AUTHENTICATION_ENABLE, false, false, BOOL, defaultValue("false"))
                .add(ENCRYPTION_ENABLE, false, false, BOOL, defaultValue("false"))
                // Hidden parameters for internal use
                .add(MAX_BLOCK_MS, false, false, NON_NEGATIVE_LONG, defaultValue("100"))
                .add(METADATA_MAX_IDLE_MS, false, false, POSITIVE_LONG, defaultValue("3600000"))
                // Child configs for encryption and authentication
                .withEnabledChildConfigs(EncryptionConfigs.spec(NAME_SPACE), ENCRYPTION_ENABLE)
                .withEnabledChildConfigs(
                        BrokerAuthenticationConfigs.spec(NAME_SPACE), AUTHENTICATION_ENABLE)
                .withEnabledChildConfigs(
                        SchemaRegistryConfigs.spec(NAME_SPACE),
                        EnablingKey.of(
                                MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED,
                                MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED));
    }

    private final EncryptionConfig<PublisherConfig> encryptionConfig;
    private final AuthenticationConfig<PublisherConfig> authenticationConfig;
    private final SchemaRegistryConfig<PublisherConfig> schemaRegistryConfig;
    private DestinationConfigurations destinationConfigurations;

    private PublisherConfig(ConfigsSpec spec, Map<String, String> configs) {
        super(spec, configs);
        this.authenticationConfig = new AuthenticationConfig<>(this, NAME_SPACE);
        this.encryptionConfig = new EncryptionConfig<>(this, isAuthenticationEnabled(), NAME_SPACE);
        this.schemaRegistryConfig = new SchemaRegistryConfig<>(this, NAME_SPACE);
    }

    public PublisherConfig(Map<String, String> configs) {
        this(spec(), configs);

        Map<String, String> values = getValues(DESTINATION_MAPPING, MAP_TO_TOPICS_SUFFIX);
        this.destinationConfigurations = DestinationConfigurations.from(values);

        postValidate();
    }

    private void postValidate() {
        String acks = get(RECORD_ACKS, ACKS, false);
        checkEnableIdempotence(acks);
        checkProducerDeliveryTimeout();
        checkSchemaConfig(true);
        checkSchemaConfig(false);
    }

    private void checkEnableIdempotence(String acks) {
        boolean enableIdempotence = getBoolean(IDEMPOTENCE_ENABLE);
        if (enableIdempotence) {
            if (!(acks.equals("all") || acks.equals("-1"))) {
                throw new ConfigException(
                        "Parameter [%s] set to true is not compatible with parameter [%s] set to %s"
                                .formatted(IDEMPOTENCE_ENABLE, RECORD_ACKS, acks));
            }

            if (getNonNegativeInt(RETRIES) == 0) {
                throw new ConfigException(
                        "Parameter [%s] set to true is not compatible with parameter [%s] set to 0"
                                .formatted(IDEMPOTENCE_ENABLE, RETRIES));
            }
        }
    }

    private void checkProducerDeliveryTimeout() {
        long linger = getNonNegativeLong(LINGER_MS);
        long requestTimeout = getNonNegativeInt(REQUEST_TIMEOUT_MS);
        long deliveryTimeout = getNonNegativeLong(DELIVERY_TIMEOUT_MS);
        if (deliveryTimeout < linger + requestTimeout) {
            throw new ConfigException(
                    "Parameter [%s] must be at least the sum of [%s] and [%s]"
                            .formatted(DELIVERY_TIMEOUT_MS, LINGER_MS, REQUEST_TIMEOUT_MS));
        }
    }

    private void checkSchemaConfig(boolean isKey) {
        String schemaPathKey =
                isKey
                        ? MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                        : MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH;
        String schemaEnabledKey =
                isKey
                        ? MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED
                        : MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED;
        String protobufMessageTypeKey =
                isKey
                        ? MESSAGE_KEY_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE
                        : MESSAGE_VALUE_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE;
        PayloadConverterType payloadConverter = getPayloadConverter(isKey);
        boolean hasSchemaPath = hasSchemaPath(isKey);
        boolean registryEnabled = isSchemaRegistryEnabled(isKey);

        if (!payloadConverter.isSchemaBased()) {
            // Schema settings would be silently ignored for these types; reject them so that a
            // misconfiguration (e.g. a forgotten payload converter type) does not go unnoticed.
            if (hasSchemaPath || registryEnabled) {
                throw new ConfigException(
                        "Schema settings are not applicable to payload converter type [%s] of the message %s: parameters [%s] and [%s] are supported only for AVRO, JSON and PROTOBUF"
                                .formatted(
                                        payloadConverter,
                                        isKey ? "key" : "value",
                                        schemaPathKey,
                                        schemaEnabledKey));
            }
            return;
        }

        if (payloadConverter == PayloadConverterType.JSON) {
            // The schema file is optional (it enables validation), but the registry-backed
            // encoding cannot work without it: with no schema to register, the serializer would
            // infer and register an empty one, which validates nothing.
            if (registryEnabled && !hasSchemaPath) {
                throw new ConfigException(
                        "Parameter [%s] requires [%s] for payload converter type [JSON]: without a local schema, an empty schema would be registered"
                                .formatted(schemaEnabledKey, schemaPathKey));
            }
            return;
        }

        // The producer owns the writer schema, so AVRO and PROTOBUF always require a local schema
        // file. Unlike the consumer side, the registry flag is not an alternative source: it only
        // selects the registry-backed encoding of that schema.
        if (!hasSchemaPath) {
            throw new ConfigException(
                    "Missing required parameter [%s]: a local schema file is mandatory for the %s payload converter"
                            .formatted(schemaPathKey, payloadConverter));
        }

        if (payloadConverter == PayloadConverterType.PROTOBUF
                && getProtobufMessageType(isKey) == null) {
            // A descriptor file may define several message types; the one to publish must be named.
            throw new ConfigException(
                    "Parameter [%s] is required if [%s] is set"
                            .formatted(protobufMessageTypeKey, schemaPathKey));
        }
    }

    private Map<String, Object> addBaseConfigs() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, getHostsList(BOOTSTRAP_SERVERS));
        configs.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, getNonNegativeLongStr(MAX_BLOCK_MS));
        configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, getBooleanStr(IDEMPOTENCE_ENABLE));
        configs.put(ProducerConfig.RETRIES_CONFIG, getNonNegativeIntStr(RETRIES));
        configs.put(ProducerConfig.LINGER_MS_CONFIG, getNonNegativeLongStr(LINGER_MS));
        configs.put(
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,
                getNonNegativeLongStr(DELIVERY_TIMEOUT_MS));
        configs.put(
                ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, getNonNegativeIntStr(REQUEST_TIMEOUT_MS));
        configs.put(
                ProducerConfig.METADATA_MAX_IDLE_CONFIG, getPositiveLongStr(METADATA_MAX_IDLE_MS));
        configs.put(ProducerConfig.ACKS_CONFIG, get(RECORD_ACKS, ACKS, false));
        configs.putAll(Utils.propsToMap(encryptionConfig.properties()));
        configs.putAll(Utils.propsToMap(authenticationConfig.properties()));
        configs.putAll(Utils.propsToMap(schemaRegistryConfig.properties()));

        return configs;
    }

    public PayloadConverterType getMessageKeyPayloadConverter() {
        return PayloadConverterType.valueOf(
                get(MESSAGE_KEY_PAYLOAD_CONVERTER, PAYLOAD_CONVERTER, false));
    }

    public PayloadConverterType getMessageValuePayloadConverter() {
        return PayloadConverterType.valueOf(
                get(MESSAGE_VALUE_PAYLOAD_CONVERTER, PAYLOAD_CONVERTER, false));
    }

    PayloadConverterType getPayloadConverter(boolean isKey) {
        return isKey ? getMessageKeyPayloadConverter() : getMessageValuePayloadConverter();
    }

    /**
     * Returns the local schema file configured for the key or the value payload converter.
     *
     * @param isKey {@code true} for the key converter, {@code false} for the value one
     * @return the configured schema {@link File}
     * @throws IllegalStateException if no schema path is configured; check {@link
     *     #hasSchemaPath(boolean)} first when the schema is optional
     */
    public File getSchemaFile(boolean isKey) {
        String schemaPathConfigKey =
                isKey
                        ? MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                        : MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH;
        String schemaPath = getFile(schemaPathConfigKey);
        if (schemaPath == null) {
            throw new IllegalStateException(
                    "No schema path configured for parameter [%s]".formatted(schemaPathConfigKey));
        }
        return Path.of(schemaPath).toFile();
    }

    public boolean hasSchemaPath(boolean isKey) {
        String schemaPathConfigKey =
                isKey
                        ? MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                        : MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH;
        return getFile(schemaPathConfigKey) != null;
    }

    public String getProtobufMessageType(boolean isKey) {
        return getText(
                isKey
                        ? MESSAGE_KEY_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE
                        : MESSAGE_VALUE_PAYLOAD_CONVERTER_PROTOBUF_MESSAGE_TYPE);
    }

    public boolean isSchemaRegistryEnabled(boolean isKey) {
        return isKey
                ? getBoolean(MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED)
                : getBoolean(MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED);
    }

    public boolean isSendConfirmationEnable() {
        return getBoolean(SEND_CONFIRMATION_ENABLE);
    }

    @Override
    public boolean isSchemaRegistryEnabled() {
        return isSchemaRegistryEnabled(true) || isSchemaRegistryEnabled(false);
    }

    public Map<String, Object> producerConfigs() {
        return Map.copyOf(addBaseConfigs());
    }

    public DestinationConfigurations getDestinationConfigurations() {
        return destinationConfigurations;
    }

    @Override
    public boolean isAuthenticationEnabled() {
        return getBoolean(AUTHENTICATION_ENABLE);
    }

    @Override
    public boolean isEncryptionEnabled() {
        return getBoolean(ENCRYPTION_ENABLE);
    }

    public EncryptionConfig<PublisherConfig> encryptionConfig() {
        return encryptionConfig;
    }

    @VisibleForTesting
    public static PublisherConfig defaultConfig() {
        return new PublisherConfig(
                Map.of(
                        BOOTSTRAP_SERVERS,
                        "localhost:9092",
                        "publisher.map.destination.to",
                        "topic"));
    }

    @VisibleForTesting
    public static PublisherConfig defaultConfig(String... kvPairs) {
        if (kvPairs.length % 2 != 0) {
            throw new IllegalArgumentException("Expected even number of key-value pairs");
        }
        Map<String, String> config =
                new HashMap<>(
                        Map.of(
                                BOOTSTRAP_SERVERS,
                                "localhost:9092",
                                "publisher.map.destination.to",
                                "topic"));
        for (int i = 0; i < kvPairs.length - 1; i += 2) {
            config.put(kvPairs[i], kvPairs[i + 1]);
        }
        return new PublisherConfig(config);
    }
}
