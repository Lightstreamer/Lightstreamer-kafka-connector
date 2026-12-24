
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
import com.lightstreamer.kafka.common.config.ConfigException;

import io.confluent.kafka.serializers.KafkaAvroSerializer;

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
import org.apache.kafka.common.serialization.Serializer;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;

/**
 * Converter and raw serializer for the Avro payload type, driven by a local Avro schema.
 *
 * @see DefaultPayloadConverter
 * @see ProtobufPayloadConverters
 */
class AvroPayloadConverters {

    /**
     * Creates the converter for the Avro payload type.
     *
     * <p>With the Schema Registry, records are written in the Confluent wire format; otherwise as
     * raw Avro binary, matching the consumer-side local-schema deserializer.
     *
     * @param schemaFile the local Avro schema file
     * @param schemaRegistryEnabled whether records are published through the Schema Registry
     * @return a new {@link AvroPayloadConverter}
     */
    static AvroPayloadConverter create(File schemaFile, boolean schemaRegistryEnabled) {
        Serializer<? super GenericRecord> serializer =
                schemaRegistryEnabled ? new KafkaAvroSerializer() : new BinaryAvroSerializer();
        return new AvroPayloadConverter(schemaFile, serializer);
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

    /**
     * Converts the JSON payload into a {@link GenericRecord} of the record schema read from a local
     * Avro schema file. The payload must follow the Avro JSON encoding.
     */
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
                throw unexpectedType(json.getNodeType(), "a JSON object", isKeyConverter());
            }
            try {
                Decoder decoder =
                        DecoderFactory.get().jsonDecoder(datumReader.getSchema(), json.toString());
                return datumReader.read(null, decoder);
            } catch (IOException | AvroRuntimeException e) {
                throw new SerializationException(
                        "Failed to convert %s JSON to Avro record: %s"
                                .formatted(isKeyConverter() ? "key" : "value", e.getMessage()),
                        e);
            }
        }
    }

    private AvroPayloadConverters() {
        // Prevent instantiation
    }
}
