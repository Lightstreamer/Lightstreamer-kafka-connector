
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

import com.lightstreamer.kafka.common.annotations.VisibleForTesting;

import org.apache.kafka.common.serialization.Serializer;

/**
 * Capability of a payload converter that knows which side of the record it has been configured for.
 *
 * <p>Kept separate from the public {@code PayloadConverter} contract so that user-provided
 * converters are not required to implement it.
 *
 * @see DefaultPayloadConverter
 */
interface KeyValueConverter {

    /**
     * Indicates whether this converter has been configured to handle record keys.
     *
     * @return {@code true} if the converter handles keys, {@code false} if it handles values
     */
    boolean isKeyConverter();

    /**
     * Returns the Kafka serializer wrapped by this converter.
     *
     * @return the wrapped {@link Serializer}
     */
    @VisibleForTesting
    Serializer<?> innerSerializer();
}
