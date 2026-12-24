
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

import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import io.confluent.kafka.serializers.KafkaJsonSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.io.File;
import java.io.IOException;

/**
 * Converters for the JSON payload type: plain pass-through, validated against a local JSON Schema,
 * or validated and published in the Confluent JSON Schema wire format.
 *
 * @see DefaultPayloadConverter
 */
class JsonPayloadConverters {

    /**
     * Creates the converter that publishes the JSON payload as plain JSON, without validation.
     *
     * @return a new {@link JsonPayloadConverter}
     * @see #withSchema(File, boolean)
     */
    static JsonPayloadConverter plain() {
        return new PlainJsonPayloadConverter();
    }

    /**
     * Creates the converter that validates the JSON payload against a local JSON Schema before
     * publishing it.
     *
     * <p>With the Schema Registry, records are written in the Confluent JSON Schema wire format
     * with the local schema registered; otherwise they are published as plain JSON.
     *
     * @param schemaFile the local JSON Schema file
     * @param schemaRegistryEnabled whether records are published through the Schema Registry
     * @return a new {@link JsonPayloadConverter}
     * @see #plain()
     */
    static JsonPayloadConverter withSchema(File schemaFile, boolean schemaRegistryEnabled) {
        return schemaRegistryEnabled
                ? new SchemaRegistryJsonPayloadConverter(schemaFile)
                : new LocalSchemaJsonPayloadConverter(schemaFile);
    }

    /**
     * Base of the JSON converters: accepts JSON objects only and hands them to the wrapped
     * serializer unchanged.
     *
     * @see PlainJsonPayloadConverter
     * @see LocalSchemaJsonPayloadConverter
     * @see SchemaRegistryJsonPayloadConverter
     */
    abstract static class JsonPayloadConverter extends DefaultPayloadConverter<JsonNode> {

        protected JsonPayloadConverter(Serializer<JsonNode> serializer) {
            super(serializer);
        }

        @Override
        protected JsonNode fromJson(JsonNode json) {
            if (!json.isObject()) {
                throw unexpectedType(json.getNodeType(), "a JSON object", isKeyConverter());
            }
            return json;
        }
    }

    /**
     * Publishes the JSON payload as plain JSON, without any validation.
     *
     * @see LocalSchemaJsonPayloadConverter
     */
    static class PlainJsonPayloadConverter extends JsonPayloadConverter {

        PlainJsonPayloadConverter() {
            super(new KafkaJsonSerializer<>());
        }
    }

    /**
     * Validates the JSON payload against a local JSON Schema before publishing it as plain JSON.
     *
     * @see PlainJsonPayloadConverter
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

    private JsonPayloadConverters() {
        // Prevent instantiation
    }
}
