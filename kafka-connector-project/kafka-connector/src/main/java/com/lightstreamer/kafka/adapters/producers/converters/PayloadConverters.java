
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

import com.google.protobuf.DynamicMessage;
import com.lightstreamer.kafka.adapters.config.PublisherConfig;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.PayloadConverterType;
import com.lightstreamer.kafka.adapters.pub.messages.converters.PayloadConverter;
import com.lightstreamer.kafka.common.config.ConfigException;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaJsonSerializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serializer;

import java.util.EnumMap;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Factory of the {@link PayloadConverter}s used to publish the key and the value of a Kafka record
 * from the JSON payload received by the connector.
 *
 * <p>For each side (key or value), the converter is selected from the configured {@link
 * PayloadConverterType} and the related schema settings, then configured with the producer
 * properties. Scalar types share stateless converters, while schema-based types (JSON, Avro,
 * Protobuf) get a fresh converter bound to the configured local schema and, when enabled, to the
 * Schema Registry.
 *
 * @see JsonPayloadConverters
 */
public final class PayloadConverters {

    private static final EnumMap<PayloadConverterType, PayloadConverter> CONVERTERS =
            new EnumMap<>(PayloadConverterType.class);

    static {
        CONVERTERS.put(
                PayloadConverterType.STRING, new JsonPayloadConverters.StringPayloadConverter());
        CONVERTERS.put(
                PayloadConverterType.INTEGER, new JsonPayloadConverters.IntegerPayloadConverter());
        CONVERTERS.put(
                PayloadConverterType.BOOLEAN, new JsonPayloadConverters.BooleanPayloadConverter());
        // CONVERTERS.put(PayloadConverterType.BYTE_ARRAY, ...);
        // CONVERTERS.put(PayloadConverterType.BYTE_BUFFER, ...);
        // CONVERTERS.put(PayloadConverterType.BYTES, ...);
        CONVERTERS.put(
                PayloadConverterType.DOUBLE, new JsonPayloadConverters.DoublePayloadConverter());
        CONVERTERS.put(
                PayloadConverterType.FLOAT, new JsonPayloadConverters.FloatPayloadConverter());
        CONVERTERS.put(PayloadConverterType.LONG, new JsonPayloadConverters.LongPayloadConverter());
        CONVERTERS.put(
                PayloadConverterType.SHORT, new JsonPayloadConverters.ShortPayloadConverter());
        CONVERTERS.put(PayloadConverterType.UUID, new JsonPayloadConverters.UUIDPayloadConverter());
    }

    /**
     * Creates and configures the {@link PayloadConverter} for the key or the value of the published
     * records, according to the given configuration.
     *
     * @param config the publisher configuration
     * @param providedConverterSupplier supplies the converter when the configured type is {@code
     *     PROVIDED}
     * @param isKey {@code true} to create the key converter, {@code false} for the value one
     * @return the configured {@code PayloadConverter}
     * @throws IllegalArgumentException if the configured type is not supported for publishing
     * @throws ConfigException if the schema settings required by the configured type are missing
     */
    public static PayloadConverter create(
            PublisherConfig config,
            Supplier<PayloadConverter> providedConverterSupplier,
            boolean isKey) {
        PayloadConverterType payloadConverterType =
                isKey
                        ? config.getMessageKeyPayloadConverter()
                        : config.getMessageValuePayloadConverter();

        PayloadConverter payloadConverter =
                switch (payloadConverterType) {
                    case PROVIDED -> Objects.requireNonNull(providedConverterSupplier.get());
                    case STRING, INTEGER, BOOLEAN, DOUBLE, FLOAT, LONG, SHORT, UUID ->
                            primitiveConverter(payloadConverterType);
                    case JSON -> jsonConverter(config, isKey);
                    case AVRO -> avroConverter(config, isKey);
                    case PROTOBUF -> protobufConverter(config, isKey);
                    default ->
                            throw new IllegalArgumentException(
                                    "Unsupported payload converter type for publishing: "
                                            + payloadConverterType);
                };
        payloadConverter.configure(config.producerConfigs(), isKey);
        return payloadConverter;
    }

    private static PayloadConverter primitiveConverter(PayloadConverterType payloadConverterType) {
        return CONVERTERS.get(payloadConverterType);
    }

    private static PayloadConverter jsonConverter(PublisherConfig config, boolean isKey) {
        boolean registryEnabled = config.isSchemaRegistryEnabled(isKey);
        if (config.hasSchemaPath(isKey)) {
            // With the Schema Registry, the local schema is registered and records are written in
            // the Confluent wire format; otherwise they are published as plain JSON. In both cases
            // the payload is validated against the local schema first.
            return registryEnabled
                    ? new JsonPayloadConverters.SchemaRegistryJsonPayloadConverter(
                            config.getSchemaFile(isKey))
                    : new JsonPayloadConverters.LocalSchemaJsonPayloadConverter(
                            config.getSchemaFile(isKey));
        }
        if (registryEnabled) {
            // Without a local schema the serializer would register an empty one inferred from
            // JsonNode, which validates nothing.
            throw new ConfigException(
                    "Parameter [%s] requires [%s] for payload converter type [JSON]: without a local schema, an empty schema would be registered"
                            .formatted(
                                    isKey
                                            ? PublisherConfig
                                                    .MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED
                                            : PublisherConfig
                                                    .MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_REGISTRY_ENABLED,
                                    isKey
                                            ? PublisherConfig
                                                    .MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                                            : PublisherConfig
                                                    .MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH));
        }
        return new JsonPayloadConverters.JsonPayloadConverter(new KafkaJsonSerializer<>());
    }

    private static PayloadConverter avroConverter(PublisherConfig config, boolean isKey) {
        if (config.hasSchemaPath(isKey)) {
            boolean registryEnabled = config.isSchemaRegistryEnabled(isKey);
            // With the Schema Registry, records are written in the Confluent wire format;
            // otherwise as raw Avro binary, matching the consumer-side local-schema deserializer.
            Serializer<? super GenericRecord> serializer =
                    registryEnabled
                            ? new KafkaAvroSerializer()
                            : new JsonPayloadConverters.BinaryAvroSerializer();
            return new JsonPayloadConverters.AvroPayloadConverter(
                    config.getSchemaFile(isKey), serializer);
        }
        // The producer owns the writer schema, so a local schema file is always required. The
        // Schema Registry, when enabled, only governs how that schema is registered and encoded.
        // PublisherConfig already enforces this; the message is kept identical for consistency.
        throw new ConfigException(
                "Missing required parameter [%s]: a local schema file is mandatory for the AVRO payload converter"
                        .formatted(
                                isKey
                                        ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                                        : PublisherConfig
                                                .MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH));
    }

    private static PayloadConverter protobufConverter(PublisherConfig config, boolean isKey) {
        if (config.hasSchemaPath(isKey)) {
            boolean registryEnabled = config.isSchemaRegistryEnabled(isKey);
            // With the Schema Registry, records are written in the Confluent wire format;
            // otherwise as raw Protobuf binary, matching the consumer-side local-schema
            // deserializer.
            Serializer<? super DynamicMessage> serializer =
                    registryEnabled
                            ? new KafkaProtobufSerializer<DynamicMessage>()
                            : new JsonPayloadConverters.BinaryProtobufSerializer();
            return new JsonPayloadConverters.ProtobufPayloadConverter(
                    config.getSchemaFile(isKey), config.getProtobufMessageType(isKey), serializer);
        }
        // PublisherConfig already enforces this; the message is kept identical for consistency.
        throw new ConfigException(
                "Missing required parameter [%s]: a local schema file is mandatory for the PROTOBUF payload converter"
                        .formatted(
                                isKey
                                        ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                                        : PublisherConfig
                                                .MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH));
    }

    private PayloadConverters() {
        // Prevent instantiation
    }
}
