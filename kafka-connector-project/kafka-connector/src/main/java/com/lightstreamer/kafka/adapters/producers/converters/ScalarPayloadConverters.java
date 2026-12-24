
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

import org.apache.kafka.common.serialization.BooleanSerializer;
import org.apache.kafka.common.serialization.DoubleSerializer;
import org.apache.kafka.common.serialization.FloatSerializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.ShortSerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.serialization.UUIDSerializer;

import java.util.UUID;

/**
 * Stateless converters for the scalar payload types, each backed by the matching Kafka serializer.
 *
 * @see DefaultPayloadConverter
 */
class ScalarPayloadConverters {

    static class StringPayloadConverter extends DefaultPayloadConverter<String> {

        StringPayloadConverter() {
            super(new StringSerializer());
        }

        @Override
        protected String fromJson(JsonNode json) {
            if (!json.isTextual()) {
                throw unexpectedType(json.getNodeType(), "STRING", isKeyConverter());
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
                throw unexpectedType(json.getNodeType(), "INTEGER", isKeyConverter());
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
                throw unexpectedType(json.getNodeType(), "BOOLEAN", isKeyConverter());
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
                throw unexpectedType(json.getNodeType(), "a number", isKeyConverter());
            }
            // Jackson parses literals beyond the double range (e.g. 1e400) as Infinity rather
            // than failing, so the overflow has to be caught here.
            double value = json.doubleValue();
            if (Double.isInfinite(value)) {
                throw unexpectedType(
                        json.getNodeType(), "a number within the DOUBLE range", isKeyConverter());
            }
            return value;
        }
    }

    static class FloatPayloadConverter extends DefaultPayloadConverter<Float> {

        FloatPayloadConverter() {
            super(new FloatSerializer());
        }

        @Override
        protected Float fromJson(JsonNode json) {
            if (!json.isNumber()) {
                throw unexpectedType(json.getNodeType(), "a number", isKeyConverter());
            }
            float value = json.floatValue();
            if (Float.isInfinite(value)) {
                throw unexpectedType(
                        json.getNodeType(), "a number within the FLOAT range", isKeyConverter());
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
                throw unexpectedType(json.getNodeType(), "LONG", isKeyConverter());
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
                throw unexpectedType(json.getNodeType(), "SHORT", isKeyConverter());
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
                throw unexpectedType(json.getNodeType(), "a UUID string", isKeyConverter());
            }
            String text = json.asText();
            try {
                return UUID.fromString(text);
            } catch (IllegalArgumentException e) {
                throw unexpectedString(text, "a valid UUID string", isKeyConverter());
            }
        }
    }

    private ScalarPayloadConverters() {
        // Prevent instantiation
    }
}
