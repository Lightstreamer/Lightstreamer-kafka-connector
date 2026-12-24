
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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeType;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.TextNode;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Map;

class DefaultPayloadConverterTest {

    private static final String TOPIC = "topic";

    // Records every interaction so that the forwarding done by the base class can be asserted
    // without a mock framework.
    private static class RecordingSerializer implements Serializer<String> {

        Map<String, ?> configs;
        Boolean isKey;
        String topic;
        String data;
        boolean closed;

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            this.configs = configs;
            this.isKey = isKey;
        }

        @Override
        public byte[] serialize(String topic, String data) {
            this.topic = topic;
            this.data = data;
            return data.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    // Minimal concrete converter: only the template behavior of the base class is under test.
    private static class TextPayloadConverter extends DefaultPayloadConverter<String> {

        TextPayloadConverter(Serializer<String> serializer) {
            super(serializer);
        }

        @Override
        protected String fromJson(JsonNode json) {
            if (!json.isTextual()) {
                throw unexpectedType(json.getNodeType(), "STRING", isKeyConverter());
            }
            return json.asText();
        }
    }

    private RecordingSerializer serializer;
    private TextPayloadConverter converter;

    @BeforeEach
    void before() {
        serializer = new RecordingSerializer();
        converter = new TextPayloadConverter(serializer);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldForwardConfigsAndKeyFlagToSerializer(boolean isKey) {
        Map<String, String> configs = Map.of("a", "b");

        converter.configure(configs, isKey);

        assertThat(serializer.configs).isSameInstanceAs(configs);
        assertThat(serializer.isKey).isEqualTo(isKey);
        assertThat(converter.isKeyConverter()).isEqualTo(isKey);
    }

    @Test
    void shouldHandleValuesByDefault() {
        assertThat(converter.isKeyConverter()).isFalse();
    }

    @Test
    void shouldSerializeConvertedValueWithSerializer() {
        byte[] bytes = converter.serialize(TOPIC, TextNode.valueOf("text"));

        assertThat(serializer.topic).isEqualTo(TOPIC);
        assertThat(serializer.data).isEqualTo("text");
        assertThat(bytes).isEqualTo("text".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void shouldReturnNullWithoutInvokingSerializerOnNullJson() {
        assertThat(converter.serialize(TOPIC, null)).isNull();
        assertThat(serializer.topic).isNull();
    }

    @Test
    void shouldNotInvokeSerializerWhenConversionFails() {
        assertThrows(
                SerializationException.class,
                () -> converter.serialize(TOPIC, NullNode.getInstance()));
        assertThat(serializer.topic).isNull();
    }

    @Test
    void shouldCloseSerializer() {
        converter.close();

        assertThat(serializer.closed).isTrue();
    }

    @Test
    void shouldExposeInnerSerializer() {
        assertThat(converter.innerSerializer()).isSameInstanceAs(serializer);
    }

    @ParameterizedTest
    @CsvSource({"true,key", "false,value"})
    void shouldLabelUnexpectedTypeWithKeyOrValue(boolean isKey, String label) {
        SerializationException e =
                DefaultPayloadConverter.unexpectedType(JsonNodeType.NUMBER, "STRING", isKey);

        assertThat(e)
                .hasMessageThat()
                .isEqualTo("Invalid " + label + ": expected STRING but found NUMBER");
    }

    @ParameterizedTest
    @CsvSource({"true,key", "false,value"})
    void shouldLabelUnexpectedStringWithKeyOrValueAndQuoteText(boolean isKey, String label) {
        SerializationException e =
                DefaultPayloadConverter.unexpectedString("", "a valid UUID string", isKey);

        // The text is quoted so that empty or blank content is visible in the message.
        assertThat(e)
                .hasMessageThat()
                .isEqualTo("Invalid " + label + ": expected a valid UUID string but found \"\"");
    }
}
