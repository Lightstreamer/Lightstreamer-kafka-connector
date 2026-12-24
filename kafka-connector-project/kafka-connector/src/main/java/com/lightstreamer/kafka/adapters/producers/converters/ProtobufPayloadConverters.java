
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
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import com.lightstreamer.kafka.common.config.ConfigException;

import io.confluent.kafka.schemaregistry.protobuf.dynamic.DynamicSchema;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;

/**
 * Converter and raw serializer for the Protobuf payload type, driven by a local binary descriptor
 * file.
 *
 * @see DefaultPayloadConverter
 * @see AvroPayloadConverters
 */
class ProtobufPayloadConverters {

    /**
     * Creates the converter for the Protobuf payload type.
     *
     * <p>With the Schema Registry, records are written in the Confluent wire format; otherwise as
     * raw Protobuf binary, matching the consumer-side local-schema deserializer.
     *
     * @param schemaFile the local binary descriptor file
     * @param messageTypeName the name of the message type to publish, among those defined in the
     *     descriptor file
     * @param schemaRegistryEnabled whether records are published through the Schema Registry
     * @return a new {@link ProtobufPayloadConverter}
     */
    static ProtobufPayloadConverter create(
            File schemaFile, String messageTypeName, boolean schemaRegistryEnabled) {
        Serializer<? super DynamicMessage> serializer =
                schemaRegistryEnabled
                        ? new KafkaProtobufSerializer<DynamicMessage>()
                        : new BinaryProtobufSerializer();
        return new ProtobufPayloadConverter(schemaFile, messageTypeName, serializer);
    }

    /**
     * Serializes a {@link DynamicMessage} as raw Protobuf binary, without the Confluent wire-format
     * header. Mirrors the consumer-side local-schema deserializer, which expects the same layout.
     */
    static class BinaryProtobufSerializer implements Serializer<DynamicMessage> {

        @Override
        public byte[] serialize(String topic, DynamicMessage data) {
            return data == null ? null : data.toByteArray();
        }
    }

    /**
     * Converts the JSON payload into a {@link DynamicMessage} of the message type named in the
     * configuration, resolved from a local binary descriptor file.
     */
    static class ProtobufPayloadConverter extends DefaultPayloadConverter<DynamicMessage> {

        // Descriptors are immutable and safe to share across concurrent conversions.
        private final Descriptor messageDescriptor;

        ProtobufPayloadConverter(
                File schemaFile,
                String messageTypeName,
                Serializer<? super DynamicMessage> serializer) {
            super(serializer);
            messageDescriptor = resolveDescriptor(schemaFile, messageTypeName);
        }

        private static Descriptor resolveDescriptor(File schemaFile, String messageTypeName) {
            Descriptor descriptor;
            try (InputStream in = Files.newInputStream(schemaFile.toPath())) {
                descriptor = DynamicSchema.parseFrom(in).getMessageDescriptor(messageTypeName);
            } catch (IOException | DescriptorValidationException e) {
                throw new RuntimeException("Failed to read Protobuf descriptor file", e);
            }
            // The configuration only checks that the type name is set, not that the descriptor
            // file defines it, so a mistyped name must be caught here rather than on the first
            // published message.
            if (descriptor == null) {
                throw new ConfigException(
                        "Message type [%s] not found in descriptor file %s"
                                .formatted(messageTypeName, schemaFile.getAbsolutePath()));
            }
            return descriptor;
        }

        @Override
        protected DynamicMessage fromJson(JsonNode json) {
            if (!json.isObject()) {
                throw unexpectedType(json.getNodeType(), "a JSON object", isKeyConverter());
            }
            DynamicMessage.Builder builder = DynamicMessage.newBuilder(messageDescriptor);
            try {
                JsonFormat.parser().merge(json.toString(), builder);
                return builder.build();
            } catch (InvalidProtocolBufferException e) {
                throw new SerializationException(
                        "Failed to convert %s JSON to Protobuf message: %s"
                                .formatted(isKeyConverter() ? "key" : "value", e.getMessage()),
                        e);
            }
        }
    }

    private ProtobufPayloadConverters() {
        // Prevent instantiation
    }
}
