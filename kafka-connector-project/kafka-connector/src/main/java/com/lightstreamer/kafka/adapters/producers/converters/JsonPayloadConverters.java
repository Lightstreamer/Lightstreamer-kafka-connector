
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
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeType;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import com.lightstreamer.kafka.adapters.pub.messages.converters.PayloadConverter;
import com.lightstreamer.kafka.common.config.ConfigException;

import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.DynamicSchema;
import io.confluent.kafka.serializers.KafkaJsonSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;

import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.Decoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.BooleanSerializer;
import org.apache.kafka.common.serialization.DoubleSerializer;
import org.apache.kafka.common.serialization.FloatSerializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.ShortSerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.serialization.UUIDSerializer;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.util.Map;
import java.util.UUID;

class JsonPayloadConverters {

    abstract static class DefaultPayloadConverter<T> implements PayloadConverter {

        // Contravariant so that serializers declared on a supertype (e.g. KafkaAvroSerializer,
        // which is a Serializer<Object>) can be wrapped without an adapter class.
        private final Serializer<? super T> serializer;
        private boolean isKey;

        protected DefaultPayloadConverter(Serializer<? super T> serializer) {
            this.serializer = serializer;
        }

        @Override
        public final void configure(Map<String, ?> configs, boolean isKey) {
            this.isKey = isKey;
            serializer.configure(configs, isKey);
        }

        @Override
        public final void close() {
            serializer.close();
        }

        @Override
        public final byte[] serialize(String topic, JsonNode data) {
            if (data == null) {
                return null;
            }
            return doSerialize(topic, fromJson(data));
        }

        protected byte[] doSerialize(String topic, T value) {
            return serializer.serialize(topic, value);
        }

        /**
         * Converts the given JSON node to the Java value handled by the wrapped serializer.
         *
         * @param node the JSON node to convert
         * @return the converted value
         * @throws SerializationException if the node cannot be converted to the expected type
         */
        protected abstract T fromJson(JsonNode node);

        /**
         * Indicates whether this converter has been configured to handle record keys.
         *
         * @return {@code true} if the converter handles keys, {@code false} if it handles values
         */
        protected boolean isKey() {
            return isKey;
        }

        /**
         * Creates an exception for a JSON node whose type does not match the expected type.
         *
         * @param nodeType the offending node type
         * @param expected a short description of the expected type
         * @param isKey {@code true} if the invalid data is a record key, {@code false} if it is a
         *     value
         * @return a new {@link SerializationException}
         */
        static SerializationException unexpectedType(
                JsonNodeType nodeType, String expected, boolean isKey) {
            return unexpected(nodeType.name(), expected, isKey);
        }

        /**
         * Creates an exception for a text whose content is not valid for the expected type. The
         * text is quoted in the message to make empty or blank content visible.
         *
         * @param found the offending text
         * @param expected a short description of the expected content
         * @param isKey {@code true} if the invalid data is a record key, {@code false} if it is a
         *     value
         * @return a new {@link SerializationException}
         */
        static SerializationException unexpectedString(
                String found, String expected, boolean isKey) {
            return unexpected("\"" + found + "\"", expected, isKey);
        }

        private static SerializationException unexpected(
                String found, String expected, boolean isKey) {
            return new SerializationException(
                    "Invalid %s: expected %s but found %s"
                            .formatted(isKey ? "key" : "value", expected, found));
        }
    }

    static class StringPayloadConverter extends DefaultPayloadConverter<String> {

        StringPayloadConverter() {
            super(new StringSerializer());
        }

        @Override
        protected String fromJson(JsonNode json) {
            if (!json.isTextual()) {
                throw unexpectedType(json.getNodeType(), "STRING", isKey());
            }
            return json.asText();
        }
    }

    static class IntegerPayloadConverter extends DefaultPayloadConverter<Integer> {

        IntegerPayloadConverter() {
            super(new IntegerSerializer());
        }

        @Override
        protected Integer fromJson(JsonNode json) {
            if (!json.isIntegralNumber() || !json.canConvertToInt()) {
                throw unexpectedType(json.getNodeType(), "INTEGER", isKey());
            }
            return json.asInt();
        }
    }

    static class BooleanPayloadConverter extends DefaultPayloadConverter<Boolean> {

        BooleanPayloadConverter() {
            super(new BooleanSerializer());
        }

        @Override
        protected Boolean fromJson(JsonNode json) {
            if (!json.isBoolean()) {
                throw unexpectedType(json.getNodeType(), "BOOLEAN", isKey());
            }
            return json.asBoolean();
        }
    }

    static class DoublePayloadConverter extends DefaultPayloadConverter<Double> {

        DoublePayloadConverter() {
            super(new DoubleSerializer());
        }

        @Override
        protected Double fromJson(JsonNode json) {
            if (!json.isNumber()) {
                throw unexpectedType(json.getNodeType(), "a number", isKey());
            }
            return json.asDouble();
        }
    }

    static class FloatPayloadConverter extends DefaultPayloadConverter<Float> {

        FloatPayloadConverter() {
            super(new FloatSerializer());
        }

        @Override
        protected Float fromJson(JsonNode json) {
            if (!json.isNumber()) {
                throw unexpectedType(json.getNodeType(), "a number", isKey());
            }
            float value = json.floatValue();
            if (Float.isInfinite(value)) {
                throw unexpectedType(
                        json.getNodeType(), "a number within the FLOAT range", isKey());
            }
            return value;
        }
    }

    static class LongPayloadConverter extends DefaultPayloadConverter<Long> {

        LongPayloadConverter() {
            super(new LongSerializer());
        }

        @Override
        protected Long fromJson(JsonNode json) {
            if (!json.isIntegralNumber() || !json.canConvertToLong()) {
                throw unexpectedType(json.getNodeType(), "LONG", isKey());
            }
            return json.asLong();
        }
    }

    static class ShortPayloadConverter extends DefaultPayloadConverter<Short> {

        ShortPayloadConverter() {
            super(new ShortSerializer());
        }

        @Override
        protected Short fromJson(JsonNode json) {
            if (!json.isIntegralNumber()
                    || !json.canConvertToInt()
                    || json.intValue() < Short.MIN_VALUE
                    || json.intValue() > Short.MAX_VALUE) {
                throw unexpectedType(json.getNodeType(), "SHORT", isKey());
            }
            return json.shortValue();
        }
    }

    static class UUIDPayloadConverter extends DefaultPayloadConverter<UUID> {

        UUIDPayloadConverter() {
            super(new UUIDSerializer());
        }

        @Override
        protected UUID fromJson(JsonNode json) {
            if (!json.isTextual()) {
                throw unexpectedType(json.getNodeType(), "a UUID string", isKey());
            }
            String text = json.asText();
            try {
                return UUID.fromString(text);
            } catch (IllegalArgumentException e) {
                throw unexpectedString(text, "a valid UUID string", isKey());
            }
        }
    }

    static class JsonPayloadConverter extends DefaultPayloadConverter<JsonNode> {

        JsonPayloadConverter(Serializer<JsonNode> serializer) {
            super(serializer);
        }

        @Override
        protected JsonNode fromJson(JsonNode json) {
            if (!json.isObject()) {
                throw unexpectedType(json.getNodeType(), "a JSON object", isKey());
            }
            return json;
        }
    }

    /**
     * Validates the JSON payload against a local JSON Schema before publishing it as plain JSON.
     *
     * @see SchemaRegistryJsonPayloadConverter
     */
    static class LocalSchemaJsonPayloadConverter extends JsonPayloadConverter {

        private final JsonSchema schema;

        LocalSchemaJsonPayloadConverter(File schemaFile) {
            this(schemaFile, new KafkaJsonSerializer<>());
        }

        protected LocalSchemaJsonPayloadConverter(
                File schemaFile, Serializer<JsonNode> serializer) {
            super(serializer);
            schema = readSchema(schemaFile);
        }

        private static JsonSchema readSchema(File schemaFile) {
            try {
                return new JsonSchema(new ObjectMapper().readTree(schemaFile));
            } catch (IOException e) {
                throw new RuntimeException("Failed to read JSON schema file", e);
            }
        }

        @Override
        protected byte[] doSerialize(String topic, JsonNode value) {
            try {
                schema.validate(value);
            } catch (Exception e) {
                throw new SerializationException("Failed to validate JSON against schema", e);
            }
            return super.doSerialize(topic, toSerializable(value));
        }

        /**
         * Returns the local schema the payload is validated against.
         *
         * @return the local {@link JsonSchema}
         */
        protected final JsonSchema schema() {
            return schema;
        }

        /**
         * Adapts the validated payload to what the wrapped serializer expects. By default the
         * payload is passed through unchanged.
         *
         * @param value the validated JSON payload
         * @return the value to hand to the serializer
         */
        protected JsonNode toSerializable(JsonNode value) {
            return value;
        }
    }

    /**
     * Validates the JSON payload against a local JSON Schema and publishes it in the Confluent JSON
     * Schema wire format, registering (or looking up) the local schema.
     *
     * <p>{@link KafkaJsonSchemaSerializer} takes no schema from its configuration: it derives the
     * schema to register from the record it is given, and a bare {@link JsonNode} carries none.
     * Wrapping the payload in a {@link JsonSchemaUtils#envelope} is how the local schema is
     * supplied to the serializer: it registers that schema and writes only the payload after the
     * wire-format header.
     *
     * @see LocalSchemaJsonPayloadConverter
     */
    static class SchemaRegistryJsonPayloadConverter extends LocalSchemaJsonPayloadConverter {

        SchemaRegistryJsonPayloadConverter(File schemaFile) {
            super(schemaFile, new KafkaJsonSchemaSerializer<>());
        }

        @Override
        protected JsonNode toSerializable(JsonNode value) {
            return JsonSchemaUtils.envelope(schema(), value);
        }
    }

    /**
     * Serializes a {@link GenericRecord} as raw Avro binary, without the Confluent wire-format
     * header. Mirrors the consumer-side local-schema deserializer, which expects the same layout.
     */
    static class BinaryAvroSerializer implements Serializer<GenericRecord> {

        private final EncoderFactory encoderFactory = EncoderFactory.get();

        @Override
        public byte[] serialize(String topic, GenericRecord data) {
            if (data == null) {
                return null;
            }
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            // The encoder is stateful, so it must be created per call.
            BinaryEncoder encoder = encoderFactory.binaryEncoder(out, null);
            try {
                new GenericDatumWriter<GenericRecord>(data.getSchema()).write(data, encoder);
                encoder.flush();
            } catch (IOException | AvroRuntimeException e) {
                throw new SerializationException("Failed to serialize Avro record", e);
            }
            return out.toByteArray();
        }
    }

    static class AvroPayloadConverter extends DefaultPayloadConverter<GenericRecord> {

        // Built once: GenericDatumReader is safe to share across concurrent read() calls once its
        // schema is set.
        private final GenericDatumReader<GenericRecord> datumReader;

        AvroPayloadConverter(File schemaFile, Serializer<? super GenericRecord> serializer) {
            super(serializer);
            datumReader = new GenericDatumReader<>(readSchema(schemaFile));
        }

        private static Schema readSchema(File schemaFile) {
            Schema schema;
            try {
                schema = new Schema.Parser().parse(schemaFile);
            } catch (IOException | AvroRuntimeException e) {
                throw new RuntimeException("Failed to read Avro schema file", e);
            }
            if (schema.getType() != Schema.Type.RECORD) {
                throw new ConfigException(
                        "Avro schema %s must be of type RECORD but found %s"
                                .formatted(schemaFile.getAbsolutePath(), schema.getType()));
            }
            return schema;
        }

        @Override
        protected GenericRecord fromJson(JsonNode json) {
            if (!json.isObject()) {
                throw unexpectedType(json.getNodeType(), "a JSON object", isKey());
            }
            try {
                Decoder decoder =
                        DecoderFactory.get().jsonDecoder(datumReader.getSchema(), json.toString());
                return datumReader.read(null, decoder);
            } catch (IOException | AvroRuntimeException e) {
                throw new SerializationException(
                        "Failed to convert %s JSON to Avro record: %s"
                                .formatted(isKey() ? "key" : "value", e.getMessage()),
                        e);
            }
        }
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
     *
     * @see AvroPayloadConverter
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
                throw unexpectedType(json.getNodeType(), "a JSON object", isKey());
            }
            DynamicMessage.Builder builder = DynamicMessage.newBuilder(messageDescriptor);
            try {
                JsonFormat.parser().merge(json.toString(), builder);
                return builder.build();
            } catch (InvalidProtocolBufferException e) {
                throw new SerializationException(
                        "Failed to convert %s JSON to Protobuf message: %s"
                                .formatted(isKey() ? "key" : "value", e.getMessage()),
                        e);
            }
        }
    }
}
