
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

import com.lightstreamer.kafka.adapters.config.PublisherConfig;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.PayloadConverterType;
import com.lightstreamer.kafka.adapters.pub.messages.converters.PayloadConverter;
import com.lightstreamer.kafka.common.config.ConfigException;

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
 * @see ScalarPayloadConverters
 * @see JsonPayloadConverters
 * @see AvroPayloadConverters
 * @see ProtobufPayloadConverters
 */
public final class PayloadConverters {

    private static final EnumMap<PayloadConverterType, PayloadConverter> SCALAR_CONVERTERS =
            new EnumMap<>(PayloadConverterType.class);

    static {
        SCALAR_CONVERTERS.put(
                PayloadConverterType.STRING, new ScalarPayloadConverters.StringPayloadConverter());
        SCALAR_CONVERTERS.put(
                PayloadConverterType.INTEGER,
                new ScalarPayloadConverters.IntegerPayloadConverter());
        SCALAR_CONVERTERS.put(
                PayloadConverterType.BOOLEAN,
                new ScalarPayloadConverters.BooleanPayloadConverter());
        // SCALAR_CONVERTERS.put(PayloadConverterType.BYTE_ARRAY, ...);
        // SCALAR_CONVERTERS.put(PayloadConverterType.BYTE_BUFFER, ...);
        // SCALAR_CONVERTERS.put(PayloadConverterType.BYTES, ...);
        SCALAR_CONVERTERS.put(
                PayloadConverterType.DOUBLE, new ScalarPayloadConverters.DoublePayloadConverter());
        SCALAR_CONVERTERS.put(
                PayloadConverterType.FLOAT, new ScalarPayloadConverters.FloatPayloadConverter());
        SCALAR_CONVERTERS.put(
                PayloadConverterType.LONG, new ScalarPayloadConverters.LongPayloadConverter());
        SCALAR_CONVERTERS.put(
                PayloadConverterType.SHORT, new ScalarPayloadConverters.ShortPayloadConverter());
        SCALAR_CONVERTERS.put(
                PayloadConverterType.UUID, new ScalarPayloadConverters.UUIDPayloadConverter());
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
     * @throws ConfigException if the configured schema file cannot be used by the configured type,
     *     such as an Avro schema whose root is not a record or a Protobuf descriptor that does not
     *     define the configured message type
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
                            scalarConverter(payloadConverterType);
                    case JSON ->
                            // The local schema is optional for JSON only; the Schema Registry
                            // without it is rejected by PublisherConfig.
                            config.hasSchemaPath(isKey)
                                    ? JsonPayloadConverters.withSchema(
                                            config.getSchemaFile(isKey),
                                            config.isSchemaRegistryEnabled(isKey))
                                    : JsonPayloadConverters.plain();
                    case AVRO ->
                            AvroPayloadConverters.create(
                                    config.getSchemaFile(isKey),
                                    config.isSchemaRegistryEnabled(isKey));
                    case PROTOBUF ->
                            ProtobufPayloadConverters.create(
                                    config.getSchemaFile(isKey),
                                    config.getProtobufMessageType(isKey),
                                    config.isSchemaRegistryEnabled(isKey));
                    default ->
                            throw new IllegalArgumentException(
                                    "Unsupported payload converter type for publishing: "
                                            + payloadConverterType);
                };
        payloadConverter.configure(config.producerConfigs(), isKey);
        return payloadConverter;
    }

    private static PayloadConverter scalarConverter(PayloadConverterType payloadConverterType) {
        return SCALAR_CONVERTERS.get(payloadConverterType);
    }

    private PayloadConverters() {
        // Prevent instantiation
    }
}
