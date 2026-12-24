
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
import com.fasterxml.jackson.databind.node.JsonNodeType;
import com.lightstreamer.kafka.adapters.pub.messages.converters.PayloadConverter;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

/**
 * Base {@link PayloadConverter} that converts the JSON payload to a Java value and hands it to a
 * wrapped Kafka {@link Serializer}.
 *
 * <p>Subclasses implement {@link #fromJson(JsonNode)} to produce the value the serializer expects.
 * Configuration and lifecycle calls are forwarded to the serializer, so registry-backed serializers
 * that connect in {@code configure()} work unchanged.
 *
 * @param <T> the type of the value handled by the wrapped serializer
 * @see ScalarPayloadConverters
 * @see JsonPayloadConverters
 * @see AvroPayloadConverters
 * @see ProtobufPayloadConverters
 */
abstract class DefaultPayloadConverter<T> implements PayloadConverter, KeyValueConverter {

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

    @Override
    public boolean isKeyConverter() {
        return isKey;
    }

    @Override
    public Serializer<? super T> innerSerializer() {
        return serializer;
    }

    /**
     * Creates an exception for a JSON node whose type does not match the expected type.
     *
     * @param nodeType the offending node type
     * @param expected a short description of the expected type
     * @param isKey {@code true} if the invalid data is a record key, {@code false} if it is a value
     * @return a new {@link SerializationException}
     */
    static SerializationException unexpectedType(
            JsonNodeType nodeType, String expected, boolean isKey) {
        return unexpected(nodeType.name(), expected, isKey);
    }

    /**
     * Creates an exception for a text whose content is not valid for the expected type. The text is
     * quoted in the message to make empty or blank content visible.
     *
     * @param found the offending text
     * @param expected a short description of the expected content
     * @param isKey {@code true} if the invalid data is a record key, {@code false} if it is a value
     * @return a new {@link SerializationException}
     */
    static SerializationException unexpectedString(String found, String expected, boolean isKey) {
        return unexpected("\"" + found + "\"", expected, isKey);
    }

    private static SerializationException unexpected(String found, String expected, boolean isKey) {
        return new SerializationException(
                "Invalid %s: expected %s but found %s"
                        .formatted(isKey ? "key" : "value", expected, found));
    }
}
