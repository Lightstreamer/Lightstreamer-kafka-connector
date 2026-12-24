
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

import static com.google.common.truth.Truth.assertThat;

import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeType;
import com.lightstreamer.kafka.adapters.pub.messages.converters.PayloadConverter;

import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Stream;

class ScalarPayloadConvertersTest {

    private static final String TOPIC = "topic";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    // Builds the node the same way MessagePublisher does when it parses a client message, so the
    // converters are tested with the node types Jackson actually produces (for example, IntNode
    // or LongNode for integers and DoubleNode for decimals).
    private static JsonNode json(String text) {
        try {
            return MAPPER.readTree(text);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Arguments invalidInput(
            String name, Supplier<PayloadConverter> supplier, JsonNode json) {
        return Arguments.of(name, supplier, json);
    }

    // One case per throw site in the converters, so that every place that reports invalid data is
    // checked for passing its key/value side to the error helpers: Double, Float and UUID have two
    // each.
    static Stream<Arguments> provideConvertersWithInvalidInput() {
        Stream<Arguments> cases =
                Stream.of(
                        invalidInput(
                                "String",
                                ScalarPayloadConverters.StringPayloadConverter::new,
                                json("123")),
                        invalidInput(
                                "Integer",
                                ScalarPayloadConverters.IntegerPayloadConverter::new,
                                json("\"1\"")),
                        invalidInput(
                                "Boolean",
                                ScalarPayloadConverters.BooleanPayloadConverter::new,
                                json("\"true\"")),
                        invalidInput(
                                "Double",
                                ScalarPayloadConverters.DoublePayloadConverter::new,
                                json("\"1.5\"")),
                        invalidInput(
                                "Double out of range",
                                ScalarPayloadConverters.DoublePayloadConverter::new,
                                json("1e400")),
                        invalidInput(
                                "Float",
                                ScalarPayloadConverters.FloatPayloadConverter::new,
                                json("\"1.5\"")),
                        invalidInput(
                                "Float out of range",
                                ScalarPayloadConverters.FloatPayloadConverter::new,
                                json("1e40")),
                        invalidInput(
                                "Long",
                                ScalarPayloadConverters.LongPayloadConverter::new,
                                json("\"1\"")),
                        invalidInput(
                                "Short",
                                ScalarPayloadConverters.ShortPayloadConverter::new,
                                json("\"1\"")),
                        invalidInput(
                                "UUID",
                                ScalarPayloadConverters.UUIDPayloadConverter::new,
                                json("123")),
                        invalidInput(
                                "UUID text",
                                ScalarPayloadConverters.UUIDPayloadConverter::new,
                                json("\"not-a-uuid\"")));
        return cases.flatMap(
                c -> {
                    Object[] a = c.get();
                    return Stream.of(
                            Arguments.of(a[0], a[1], a[2], true, "key"),
                            Arguments.of(a[0], a[1], a[2], false, "value"));
                });
    }

    @ParameterizedTest(name = "{0}, isKey={3}")
    @MethodSource("provideConvertersWithInvalidInput")
    void shouldReportKeyOrValueInErrorMessage(
            String name,
            Supplier<PayloadConverter> converterSupplier,
            JsonNode invalidInput,
            boolean isKey,
            String expectedLabel) {
        try (PayloadConverter converter = converterSupplier.get()) {
            converter.configure(Map.of(), isKey);

            SerializationException ce =
                    assertThrows(
                            SerializationException.class,
                            () -> converter.serialize(TOPIC, invalidInput));
            assertThat(ce).hasMessageThat().startsWith("Invalid " + expectedLabel + ":");
        }
    }

    private static Arguments expectedType(
            String name, Supplier<PayloadConverter> supplier, String expectedType) {
        return Arguments.of(name, supplier, expectedType);
    }

    // A JSON null never reaches a converter through MessagePublisher (a null value is rejected
    // upstream, a null key is normalized to a Java null), so this pins a defensive invariant: a
    // NullNode must be rejected as a type error, not coerced the way Jackson does by default
    // (asText() -> "null", asInt() -> 0, asBoolean() -> false).
    static Stream<Arguments> provideConvertersWithExpectedType() {
        return Stream.of(
                expectedType(
                        "String", ScalarPayloadConverters.StringPayloadConverter::new, "STRING"),
                expectedType(
                        "Integer", ScalarPayloadConverters.IntegerPayloadConverter::new, "INTEGER"),
                expectedType(
                        "Boolean", ScalarPayloadConverters.BooleanPayloadConverter::new, "BOOLEAN"),
                expectedType(
                        "Double", ScalarPayloadConverters.DoublePayloadConverter::new, "a number"),
                expectedType(
                        "Float", ScalarPayloadConverters.FloatPayloadConverter::new, "a number"),
                expectedType("Long", ScalarPayloadConverters.LongPayloadConverter::new, "LONG"),
                expectedType("Short", ScalarPayloadConverters.ShortPayloadConverter::new, "SHORT"),
                expectedType(
                        "UUID",
                        ScalarPayloadConverters.UUIDPayloadConverter::new,
                        "a UUID string"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("provideConvertersWithExpectedType")
    void shouldRejectJsonNull(
            String name, Supplier<PayloadConverter> converterSupplier, String expectedType) {
        try (PayloadConverter converter = converterSupplier.get()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class,
                            () -> converter.serialize(TOPIC, json("null")));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo("Invalid value: expected " + expectedType + " but found NULL");
        }
    }

    static Stream<Arguments> provideValidTextNodes() {
        return Stream.of(
                Arguments.of(json("\"\""), new byte[0]),
                Arguments.of(json("\"test\""), "test".getBytes()));
    }

    @ParameterizedTest
    @MethodSource("provideValidTextNodes")
    void shouldConvertToString(JsonNode textNode, byte[] expected) {
        try (ScalarPayloadConverters.StringPayloadConverter converter =
                new ScalarPayloadConverters.StringPayloadConverter()) {

            byte[] result = converter.serialize(TOPIC, textNode);
            assertThat(result).isEqualTo(expected);
        }
    }

    static Stream<Arguments> provideInvalidTextNodes() {
        return Stream.of(Arguments.of(json("123"), JsonNodeType.NUMBER));
    }

    @ParameterizedTest
    @MethodSource("provideInvalidTextNodes")
    void shouldFailToConvertToString(JsonNode node, JsonNodeType foundType) {
        try (ScalarPayloadConverters.StringPayloadConverter converter =
                new ScalarPayloadConverters.StringPayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class, () -> converter.serialize(TOPIC, node));
            assertThat(ce)
                    .hasMessageThat()
                    .contains("Invalid value: expected STRING but found " + foundType);
        }
    }

    static Stream<Arguments> provideValidIntNodes() {
        return Stream.of(
                Arguments.of(json("1"), ByteBuffer.allocate(4).putInt(1).array()),
                Arguments.of(json("0"), ByteBuffer.allocate(4).putInt(0).array()),
                Arguments.of(json("-1"), ByteBuffer.allocate(4).putInt(-1).array()),
                Arguments.of(
                        json("2147483647"),
                        ByteBuffer.allocate(4).putInt(Integer.MAX_VALUE).array()));
    }

    @ParameterizedTest
    @MethodSource("provideValidIntNodes")
    void shouldConvertToInteger(JsonNode intNode, byte[] expected) {
        try (ScalarPayloadConverters.IntegerPayloadConverter converter =
                new ScalarPayloadConverters.IntegerPayloadConverter()) {

            byte[] result = converter.serialize(TOPIC, intNode);
            assertThat(result).isEqualTo(expected);
        }
    }

    static Stream<Arguments> provideInvalidIntNodes() {
        return Stream.of(
                // Fails only !isIntegralNumber(): the value is within the int range.
                Arguments.of(json("1.5"), JsonNodeType.NUMBER),
                // Fails only !canConvertToInt(): asInt() would wrap around to 1.
                Arguments.of(json("4294967297"), JsonNodeType.NUMBER));
    }

    @ParameterizedTest
    @MethodSource("provideInvalidIntNodes")
    void shouldFailToConvertToInteger(JsonNode node, JsonNodeType foundType) {
        try (ScalarPayloadConverters.IntegerPayloadConverter converter =
                new ScalarPayloadConverters.IntegerPayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class, () -> converter.serialize(TOPIC, node));
            assertThat(ce)
                    .hasMessageThat()
                    .contains("Invalid value: expected INTEGER but found " + foundType);
        }
    }

    static Stream<Arguments> provideValidBooleanNodes() {
        return Stream.of(
                Arguments.of(json("true"), ByteBuffer.allocate(1).put((byte) 1).array()),
                Arguments.of(json("false"), ByteBuffer.allocate(1).put((byte) 0).array()));
    }

    @ParameterizedTest
    @MethodSource("provideValidBooleanNodes")
    void shouldConvertToBoolean(JsonNode booleanNode, byte[] expected) {
        try (ScalarPayloadConverters.BooleanPayloadConverter converter =
                new ScalarPayloadConverters.BooleanPayloadConverter()) {

            byte[] result = converter.serialize(TOPIC, booleanNode);
            assertThat(result).isEqualTo(expected);
        }
    }

    static Stream<Arguments> provideInvalidBooleanNodes() {
        // A boolean-looking string must not be accepted as a boolean.
        return Stream.of(Arguments.of(json("\"true\""), JsonNodeType.STRING));
    }

    @ParameterizedTest
    @MethodSource("provideInvalidBooleanNodes")
    void shouldFailToConvertToBoolean(JsonNode node, JsonNodeType foundType) {
        try (ScalarPayloadConverters.BooleanPayloadConverter converter =
                new ScalarPayloadConverters.BooleanPayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class, () -> converter.serialize(TOPIC, node));
            assertThat(ce)
                    .hasMessageThat()
                    .contains("Invalid value: expected BOOLEAN but found " + foundType);
        }
    }

    static Stream<Arguments> provideValidDoubleNodes() {
        return Stream.of(
                Arguments.of(json("3.14"), ByteBuffer.allocate(8).putDouble(3.14).array()),
                Arguments.of(json("100"), ByteBuffer.allocate(8).putDouble(100).array()),
                Arguments.of(
                        json("1.7976931348623157e308"),
                        ByteBuffer.allocate(8).putDouble(Double.MAX_VALUE).array()));
    }

    @ParameterizedTest
    @MethodSource("provideValidDoubleNodes")
    void shouldConvertToDouble(JsonNode doubleNode, byte[] expected) {
        try (ScalarPayloadConverters.DoublePayloadConverter converter =
                new ScalarPayloadConverters.DoublePayloadConverter()) {

            byte[] result = converter.serialize(TOPIC, doubleNode);
            assertThat(result).isEqualTo(expected);
        }
    }

    static Stream<Arguments> provideInvalidDoubleNodes() {
        // A numeric-looking string must not be accepted as a number.
        return Stream.of(Arguments.of(json("\"1.5\""), JsonNodeType.STRING));
    }

    @ParameterizedTest
    @MethodSource("provideInvalidDoubleNodes")
    void shouldFailToConvertToDouble(JsonNode node, JsonNodeType foundType) {
        try (ScalarPayloadConverters.DoublePayloadConverter converter =
                new ScalarPayloadConverters.DoublePayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class, () -> converter.serialize(TOPIC, node));
            assertThat(ce)
                    .hasMessageThat()
                    .contains("Invalid value: expected a number but found " + foundType);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"1e400", "-1e400"})
    void shouldFailToConvertToDoubleWhenOutOfRange(String text) {
        try (ScalarPayloadConverters.DoublePayloadConverter converter =
                new ScalarPayloadConverters.DoublePayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class,
                            () -> converter.serialize(TOPIC, json(text)));
            assertThat(ce)
                    .hasMessageThat()
                    .contains("Invalid value: expected a number within the DOUBLE range");
        }
    }

    static Stream<Arguments> provideValidFloatNodes() {
        return Stream.of(
                Arguments.of(json("3.14"), ByteBuffer.allocate(4).putFloat(3.14f).array()),
                Arguments.of(json("100"), ByteBuffer.allocate(4).putFloat(100).array()),
                Arguments.of(
                        json("3.4028235e38"),
                        ByteBuffer.allocate(4).putFloat(Float.MAX_VALUE).array()));
    }

    @ParameterizedTest
    @MethodSource("provideValidFloatNodes")
    void shouldConvertToFloat(JsonNode floatNode, byte[] expected) {
        try (ScalarPayloadConverters.FloatPayloadConverter converter =
                new ScalarPayloadConverters.FloatPayloadConverter()) {

            byte[] result = converter.serialize(TOPIC, floatNode);
            assertThat(result).isEqualTo(expected);
        }
    }

    static Stream<Arguments> provideInvalidFloatNodes() {
        // A numeric-looking string must not be accepted as a number.
        return Stream.of(Arguments.of(json("\"1.5\""), JsonNodeType.STRING));
    }

    @ParameterizedTest
    @MethodSource("provideInvalidFloatNodes")
    void shouldFailToConvertToFloat(JsonNode node, JsonNodeType foundType) {
        try (ScalarPayloadConverters.FloatPayloadConverter converter =
                new ScalarPayloadConverters.FloatPayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class, () -> converter.serialize(TOPIC, node));
            assertThat(ce)
                    .hasMessageThat()
                    .contains("Invalid value: expected a number but found " + foundType);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"1e40", "-1e40"})
    void shouldFailToConvertToFloatWhenOutOfRange(String text) {
        try (ScalarPayloadConverters.FloatPayloadConverter converter =
                new ScalarPayloadConverters.FloatPayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class,
                            () -> converter.serialize(TOPIC, json(text)));
            assertThat(ce)
                    .hasMessageThat()
                    .contains("Invalid value: expected a number within the FLOAT range");
        }
    }

    static Stream<Arguments> provideValidLongNodes() {
        return Stream.of(
                Arguments.of(json("123"), ByteBuffer.allocate(8).putLong(123L).array()),
                Arguments.of(
                        json("9223372036854775807"),
                        ByteBuffer.allocate(8).putLong(Long.MAX_VALUE).array()));
    }

    @ParameterizedTest
    @MethodSource("provideValidLongNodes")
    void shouldConvertToLong(JsonNode longNode, byte[] expected) {
        try (ScalarPayloadConverters.LongPayloadConverter converter =
                new ScalarPayloadConverters.LongPayloadConverter()) {

            byte[] result = converter.serialize(TOPIC, longNode);
            assertThat(result).isEqualTo(expected);
        }
    }

    static Stream<Arguments> provideInvalidLongNodes() {
        return Stream.of(
                // Fails only !isIntegralNumber(): the value is within the long range.
                Arguments.of(json("1.5"), JsonNodeType.NUMBER),
                // Fails only !canConvertToLong(): the value is integral but exceeds Long.MAX_VALUE.
                Arguments.of(json("9223372036854775808"), JsonNodeType.NUMBER));
    }

    @ParameterizedTest
    @MethodSource("provideInvalidLongNodes")
    void shouldFailToConvertToLong(JsonNode node, JsonNodeType foundType) {
        try (ScalarPayloadConverters.LongPayloadConverter converter =
                new ScalarPayloadConverters.LongPayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class, () -> converter.serialize(TOPIC, node));
            assertThat(ce)
                    .hasMessageThat()
                    .contains("Invalid value: expected LONG but found " + foundType);
        }
    }

    static Stream<Arguments> provideValidShortNodes() {
        return Stream.of(
                Arguments.of(json("123"), ByteBuffer.allocate(2).putShort((short) 123).array()),
                Arguments.of(
                        json("32767"), ByteBuffer.allocate(2).putShort(Short.MAX_VALUE).array()),
                Arguments.of(
                        json("-32768"), ByteBuffer.allocate(2).putShort(Short.MIN_VALUE).array()));
    }

    @ParameterizedTest
    @MethodSource("provideValidShortNodes")
    void shouldConvertToShort(JsonNode shortNode, byte[] expected) {
        try (ScalarPayloadConverters.ShortPayloadConverter converter =
                new ScalarPayloadConverters.ShortPayloadConverter()) {

            byte[] result = converter.serialize(TOPIC, shortNode);
            assertThat(result).isEqualTo(expected);
        }
    }

    static Stream<Arguments> provideInvalidShortNodes() {
        return Stream.of(
                // Fails only !isIntegralNumber(): intValue() is 1, a valid short.
                Arguments.of(json("1.5"), JsonNodeType.NUMBER),
                // Fails only !canConvertToInt(): intValue() wraps around to 1, a valid short.
                Arguments.of(json("4294967297"), JsonNodeType.NUMBER),
                // Fails only intValue() < Short.MIN_VALUE.
                Arguments.of(json("-32769"), JsonNodeType.NUMBER),
                // Fails only intValue() > Short.MAX_VALUE.
                Arguments.of(json("32768"), JsonNodeType.NUMBER));
    }

    @ParameterizedTest
    @MethodSource("provideInvalidShortNodes")
    void shouldFailToConvertToShort(JsonNode node, JsonNodeType foundType) {
        try (ScalarPayloadConverters.ShortPayloadConverter converter =
                new ScalarPayloadConverters.ShortPayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class, () -> converter.serialize(TOPIC, node));
            assertThat(ce)
                    .hasMessageThat()
                    .contains("Invalid value: expected SHORT but found " + foundType);
        }
    }

    static Stream<Arguments> provideValidUuidNodes() {
        return Stream.of(
                Arguments.of(
                        json("\"123e4567-e89b-12d3-a456-426614174000\""),
                        "123e4567-e89b-12d3-a456-426614174000"),
                // The serialized form is the canonical lowercase representation.
                Arguments.of(
                        json("\"123E4567-E89B-12D3-A456-426614174000\""),
                        "123e4567-e89b-12d3-a456-426614174000"));
    }

    @ParameterizedTest
    @MethodSource("provideValidUuidNodes")
    void shouldConvertToUuid(JsonNode uuidNode, String expected) {
        try (ScalarPayloadConverters.UUIDPayloadConverter converter =
                new ScalarPayloadConverters.UUIDPayloadConverter()) {

            byte[] result = converter.serialize(TOPIC, uuidNode);
            assertThat(result).isEqualTo(expected.getBytes(StandardCharsets.UTF_8));
        }
    }

    static Stream<Arguments> provideInvalidUuidNodes() {
        return Stream.of(Arguments.of(json("123"), JsonNodeType.NUMBER));
    }

    @ParameterizedTest
    @MethodSource("provideInvalidUuidNodes")
    void shouldFailToConvertToUuid(JsonNode node, JsonNodeType foundType) {
        try (ScalarPayloadConverters.UUIDPayloadConverter converter =
                new ScalarPayloadConverters.UUIDPayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class, () -> converter.serialize(TOPIC, node));
            assertThat(ce)
                    .hasMessageThat()
                    .contains("Invalid value: expected a UUID string but found " + foundType);
        }
    }

    @Test
    void shouldFailToConvertToUuidWhenTextIsNotAValidUuid() {
        try (ScalarPayloadConverters.UUIDPayloadConverter converter =
                new ScalarPayloadConverters.UUIDPayloadConverter()) {

            SerializationException ce =
                    assertThrows(
                            SerializationException.class,
                            () -> converter.serialize(TOPIC, json("\"not-a-uuid\"")));
            assertThat(ce)
                    .hasMessageThat()
                    .contains(
                            "Invalid value: expected a valid UUID string but found \"not-a-uuid\"");
        }
    }
}
