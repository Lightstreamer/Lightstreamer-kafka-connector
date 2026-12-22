
/*
 * Copyright (C) 2024 Lightstreamer Srl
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

package com.lightstreamer.kafka.adapters.config;

import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.BOOL;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.DIRECTORY;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.FILE;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.HOST;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.HOST_LIST;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.INT;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.NON_NEGATIVE_INT;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.NON_NEGATIVE_LONG;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.POSITIVE_INT;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.POSITIVE_LONG;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.TEXT;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.TEXT_LIST;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.THREADS;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.URL;

import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfParameter;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.Type;
import com.lightstreamer.kafka.common.config.ConfigException;

import java.io.File;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public abstract class AbstractConfig implements Config {

    public static final String ADAPTERS_CONF_ID = "adapters_conf.id";

    private final ConfigsSpec configSpec;
    private final Map<String, String> configuration;

    protected AbstractConfig(ConfigsSpec spec, Map<String, String> configs) {
        configSpec = spec;
        configuration = Collections.unmodifiableMap(configSpec.parse(configs));
    }

    public final Map<String, String> configuration() {
        return configuration;
    }

    public final String getIntStr(String configKey) {
        return get(configKey, INT, false);
    }

    public int getInt(String configKey) {
        return Integer.parseInt(get(configKey, INT, true));
    }

    public final String getPositiveIntStr(String configKey) {
        return get(configKey, POSITIVE_INT, false);
    }

    public int getPositiveInt(String configKey) {
        return Integer.parseInt(get(configKey, POSITIVE_INT, true));
    }

    public final String getNonNegativeIntStr(String configKey) {
        return get(configKey, NON_NEGATIVE_INT, false);
    }

    public int getNonNegativeInt(String configKey) {
        return Integer.parseInt(get(configKey, NON_NEGATIVE_INT, true));
    }

    public final String getPositiveLongStr(String configKey) {
        return get(configKey, POSITIVE_LONG, false);
    }

    public final long getPositiveLong(String configKey) {
        return Long.parseLong(get(configKey, POSITIVE_LONG, true));
    }

    public final String getNonNegativeLongStr(String configKey) {
        return get(configKey, NON_NEGATIVE_LONG, false);
    }

    public final long getNonNegativeLong(String configKey) {
        return Long.parseLong(get(configKey, NON_NEGATIVE_LONG, true));
    }

    public final String getThreads(String configKey) {
        return get(configKey, THREADS, false);
    }

    /**
     * (non-Javadoc)
     *
     * @see com.lightstreamer.kafka.adapters.config.Config#getText(java.lang.String)
     */
    @Override
    public final String getText(String configKey) {
        return get(configKey, TEXT, false);
    }

    public final String getText(String configKey, boolean forceRequired) {
        return get(configKey, TEXT, forceRequired);
    }

    public final List<String> getTextList(String configKey) {
        return getTextList(configKey, false);
    }

    public final List<String> getTextList(String configKey, boolean forceRequired) {
        String value = get(configKey, TEXT_LIST, forceRequired);
        String[] elements = new String[0];
        if (value != null) {
            elements = value.split(",");
            if (elements.length == 1 && elements[0].isBlank()) {
                return Collections.emptyList();
            }
        }
        return Arrays.asList(elements);
    }

    public final String getBooleanStr(String configKey) {
        return get(configKey, BOOL, false);
    }

    /**
     * (non-Javadoc)
     *
     * @see com.lightstreamer.kafka.adapters.config.Config#getBoolean(java.lang.String)
     */
    @Override
    public final boolean getBoolean(String configKey) {
        return get(configKey, BOOL, true).equals(Boolean.TRUE.toString());
    }

    public final String getHost(String configKey) {
        return get(configKey, HOST, false);
    }

    public final String getUrl(String configKey) {
        return get(configKey, URL, false);
    }

    public final String getHostsList(String configKey) {
        return get(configKey, HOST_LIST, false);
    }

    public final String getDirectory(String configKey) {
        return get(configKey, DIRECTORY, false);
    }

    public final String getFile(String configKey) {
        return getFile(configKey, false);
    }

    public final String getFile(String configKey, boolean forceRequired) {
        return get(configKey, FILE, forceRequired);
    }

    public final String get(String key, Type type, boolean forceRequired) {
        ConfParameter param = configSpec.findParameter(key);
        if (param != null && param.type().equals(type)) {
            String value = configuration.get(key);
            if (forceRequired && value == null) {
                throw new ConfigException("Missing required parameter [%s]".formatted(key));
            }
            return value;
        }
        throw new ConfigException(
                "No parameter [%s] of %s type is present in the configuration"
                        .formatted(key, type));
    }

    public final Map<String, String> getValues(String configKey) {
        return getValues(configKey, null);
    }

    public final Map<String, String> getValues(String configKey, String suffix) {
        ConfParameter param = configSpec.findParameter(configKey, suffix);
        if (param.multiple()) {
            Map<String, String> newMap = new HashMap<>();
            for (Map.Entry<String, String> e : configuration.entrySet()) {
                Optional<String> infix = ConfigsSpec.extractInfix(param, e.getKey());
                if (infix.isPresent()) {
                    newMap.put(infix.get(), e.getValue());
                }
            }
            return newMap;
        }
        return Collections.emptyMap();
    }

    public static final Map<String, String> resolveFilePaths(
            ConfigsSpec configSpec, Map<String, String> config, File configDir) {
        Map<String, String> updatedConfigs = new HashMap<>(config);
        String adapterDirPath = configDir.getAbsolutePath();
        List<ConfParameter> confParams = configSpec.getByType(FILE);
        for (ConfParameter confParameter : confParams) {
            String value = updatedConfigs.get(confParameter.name());
            if (value != null && !value.isBlank()) {
                if (Paths.get(value).isAbsolute()) {
                    continue;
                }
                String replacedValue = Paths.get(adapterDirPath, value).toString();
                updatedConfigs.put(confParameter.name(), replacedValue);
            }
        }
        return updatedConfigs;
    }
}
