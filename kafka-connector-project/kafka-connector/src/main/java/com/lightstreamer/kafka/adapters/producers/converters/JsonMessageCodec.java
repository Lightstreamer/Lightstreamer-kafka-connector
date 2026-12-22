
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

import com.fasterxml.jackson.databind.JsonNode;
import com.lightstreamer.kafka.adapters.config.PublisherConfig;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.EvaluatorType;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.PayloadConverterType;
import com.lightstreamer.kafka.adapters.pub.messages.converters.PayloadConverter;
import com.lightstreamer.kafka.common.config.ConfigException;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaJsonSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serializer;

import java.util.EnumMap;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Resolves a pair of {@link EvaluatorType}s into the matching JSON conversion and Kafka
 * serialization components for publishing records.
 *
 * <p>A codec is the single source of truth for a key/value type pair: the {@link
 * JsonMessageConverter} returned by {@link #converter()} and the {@link Serializer}s returned by
 * {@link #payloadConverter()} and {@link #valueSerializer()} are guaranteed to agree on the Java
 * types {@code K} and {@code V}.
 *
 * @see JsonMessageConverter
 * @param <K> the type of the key in the Kafka record
 * @param <V> the type of the value in the Kafka record
 */
public final class JsonMessageCodec {

    private static final EnumMap<PayloadConverterType, PayloadConverter> CONVERTERS =
            new EnumMap<>(PayloadConverterType.class);

    static {
        CONVERTERS.put(
                PayloadConverterType.STRING, new JsonPayloadConverters.StringPayloadConverter());
        CONVERTERS.put(
                PayloadConverterType.INTEGER, new JsonPayloadConverters.IntegerPayloadConverter());
        CONVERTERS.put(
                PayloadConverterType.BOOLEAN, new JsonPayloadConverters.BooleanPayloadConverter());
        // SERIALIZERS.put(EvaluatorType.BYTE_ARRAY, Converters.ByteArray());
        // SERIALIZERS.put(EvaluatorType.BYTE_BUFFER, Converters.ByteBuffer());
        // SERIALIZERS.put(EvaluatorType.BYTES, Converters.Bytes());
        CONVERTERS.put(
                PayloadConverterType.DOUBLE, new JsonPayloadConverters.DoublePayloadConverter());
        CONVERTERS.put(
                PayloadConverterType.FLOAT, new JsonPayloadConverters.FloatPayloadConverter());
        CONVERTERS.put(PayloadConverterType.LONG, new JsonPayloadConverters.LongPayloadConverter());
        CONVERTERS.put(
                PayloadConverterType.SHORT, new JsonPayloadConverters.ShortPayloadConverter());
        CONVERTERS.put(PayloadConverterType.UUID, new JsonPayloadConverters.UUIDPayloadConverter());
    }

    public static PayloadConverter lookup(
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
        if ((isKey && config.hasKeySchemaFile()) || (!isKey && config.hasValueSchemaFile())) {
            return new JsonPayloadConverters.LocalSchemaJsonPayloadConverter(config);
        }
        if ((isKey && config.isSchemaRegistryEnabled(true))
                || (!isKey && config.isSchemaRegistryEnabled(false))) {
            return new JsonPayloadConverters.JsonPayloadConverter(
                    new KafkaJsonSchemaSerializer<JsonNode>());
        }
        return new JsonPayloadConverters.JsonPayloadConverter(new KafkaJsonSerializer<>());
    }

    private static PayloadConverter avroConverter(PublisherConfig config, boolean isKey) {
        if ((isKey && config.hasKeySchemaFile()) || (!isKey && config.hasValueSchemaFile())) {
            boolean registryEnabled = config.isSchemaRegistryEnabled(isKey);
            // With the Schema Registry, records are written in the Confluent wire format;
            // otherwise as raw Avro binary, matching the consumer-side local-schema deserializer.
            Serializer<? super GenericRecord> serializer =
                    registryEnabled
                            ? new KafkaAvroSerializer()
                            : new JsonPayloadConverters.BinaryAvroSerializer();
            return new JsonPayloadConverters.AvroPayloadConverter(config, serializer);
        }
        // The producer owns the writer schema, so a local schema file is always required. The
        // Schema Registry, when enabled, only governs how that schema is registered and encoded.
        throw new ConfigException(
                "Missing required parameter [%s]: a local schema file is mandatory for the AVRO payload converter"
                        .formatted(
                                isKey
                                        ? PublisherConfig.MESSAGE_KEY_PAYLOAD_CONVERTER_SCHEMA_PATH
                                        : PublisherConfig
                                                .MESSAGE_VALUE_PAYLOAD_CONVERTER_SCHEMA_PATH));
    }

    private JsonMessageCodec() {
        // Prevent instantiation
    }
}
