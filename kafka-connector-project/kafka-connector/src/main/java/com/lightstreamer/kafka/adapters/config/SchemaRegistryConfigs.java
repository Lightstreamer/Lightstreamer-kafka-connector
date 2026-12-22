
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
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.TEXT;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.DefaultHolder.defaultValue;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.namespaced;

import com.lightstreamer.kafka.adapters.config.nested.KeystoreConfigs;
import com.lightstreamer.kafka.adapters.config.nested.TlsConfigs;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SchemaRegistryProvider;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;

import java.util.Map;

public class SchemaRegistryConfigs {

    public static final String NAME_SPACE = "schema.registry";

    public static final String CONFLUENT_NAME_SPACE = ns("confluent");
    public static final String AZURE_NAME_SPACE = ns("azure");

    public static final String URL = ns("url");
    public static final String SCHEMA_REGISTRY_PROVIDER = ns("provider");

    public static final SchemaRegistryProvider DEFAULT_SCHEMA_REGISTRY_PROVIDER =
            SchemaRegistryProvider.CONFLUENT;

    // Confluent specific configs
    public static final String CONFLUENT_URL = cns("url");
    public static final String CONFLUENT_ENCRYPTION_NAME_SPACE = cns("encryption");
    public static final String CONFLUENT_SSL_ENABLED_PROTOCOLS =
            cens(TlsConfigs.SSL_ENABLED_PROTOCOLS);
    public static final String CONFLUENT_SSL_PROTOCOL = cens(TlsConfigs.SSL_PROTOCOL);

    public static final String CONFLUENT_TRUSTSTORE_TYPE = cens(TlsConfigs.TRUSTSTORE_TYPE);
    public static final String CONFLUENT_TRUSTSTORE_PATH = cens(TlsConfigs.TRUSTSTORE_PATH);
    public static final String CONFLUENT_TRUSTSTORE_PASSWORD = cens(TlsConfigs.TRUSTSTORE_PASSWORD);

    public static final String CONFLUENT_KEYSTORE_ENABLE = cens(TlsConfigs.KEYSTORE_ENABLE);

    public static final String CONFLUENT_HOSTNAME_VERIFICATION_ENABLE =
            cens(TlsConfigs.HOSTNAME_VERIFICATION_ENABLE);

    public static final String CONFLUENT_SSL_CIPHER_SUITES = cens(TlsConfigs.SSL_CIPHER_SUITES);
    public static final String CONFLUENT_SSL_PROVIDER = cens(TlsConfigs.SSL_PROVIDER);
    public static final String CONFLUENT_SSL_ENGINE_FACTORY_CLASS =
            cens(TlsConfigs.SSL_ENGINE_FACTORY_CLASS);
    public static final String CONFLUENT_SSL_KEYMANAGER_ALGORITHM =
            cens(TlsConfigs.SSL_KEYMANAGER_ALGORITHM);
    public static final String CONFLUENT_SSL_SECURE_RANDOM_IMPLEMENTATION =
            cens(TlsConfigs.SSL_SECURE_RANDOM_IMPLEMENTATION);
    public static final String CONFLUENT_SSL_TRUSTMANAGER_ALGORITHM =
            cens(TlsConfigs.SSL_TRUSTMANAGER_ALGORITHM);
    public static final String CONFLUENT_SECURITY_PROVIDERS = cens(TlsConfigs.SECURITY_PROVIDERS);

    public static final String CONFLUENT_KEYSTORE_TYPE = cens(KeystoreConfigs.KEYSTORE_TYPE);
    public static final String CONFLUENT_KEYSTORE_PATH = cens(KeystoreConfigs.KEYSTORE_PATH);
    public static final String CONFLUENT_KEYSTORE_PASSWORD =
            cens(KeystoreConfigs.KEYSTORE_PASSWORD);
    public static final String CONFLUENT_KEY_PASSWORD = cens(KeystoreConfigs.KEY_PASSWORD);

    public static final String CONFLUENT_ENABLE_BASIC_AUTHENTICATION =
            cns("basic.authentication.enable");
    public static final String CONFLUENT_BASIC_AUTHENTICATION_USER_NAME =
            cns("basic.authentication.username");
    public static final String CONFLUENT_BASIC_AUTHENTICATION_USER_PASSWORD =
            cns("basic.authentication.password");

    // Azure specific configs
    public static final String AZURE_TENANT_ID = ans("tenant.id");
    public static final String AZURE_CLIENT_ID = ans("client.id");
    public static final String AZURE_CLIENT_SECRET = ans("client.secret");

    static ConfigsSpec spec() {
        return new ConfigsSpec("schemaRegistry")
                .add(URL, true, false, ConfType.URL)
                .add(
                        SCHEMA_REGISTRY_PROVIDER,
                        true,
                        false,
                        ConfType.SCHEMA_REGISTRY_PROVIDER,
                        defaultValue(DEFAULT_SCHEMA_REGISTRY_PROVIDER.toString()))
                .withEnabledChildConfigs(
                        new ConfigsSpec("confluent")
                                // .add(
                                //         CONFLUENT_URL,
                                //         true,
                                //         false,
                                //         ConfType.URL,
                                //         defaultValue(sourceParams -> sourceParams.get(URL)))
                                .add(
                                        CONFLUENT_ENABLE_BASIC_AUTHENTICATION,
                                        false,
                                        false,
                                        BOOL,
                                        defaultValue("false"))
                                .withEnabledChildConfigs(
                                        new ConfigsSpec("basicAuthentication")
                                                .add(
                                                        CONFLUENT_BASIC_AUTHENTICATION_USER_NAME,
                                                        true,
                                                        false,
                                                        TEXT)
                                                .add(
                                                        CONFLUENT_BASIC_AUTHENTICATION_USER_PASSWORD,
                                                        true,
                                                        false,
                                                        TEXT),
                                        CONFLUENT_ENABLE_BASIC_AUTHENTICATION)
                                // .withEnabledChildConfigs(
                                //         TlsConfigs.spec(CONFLUENT_ENCRYPTION_NAME_SPACE),
                                //         (map, key) -> {
                                //             return map.get(key).startsWith("https://");
                                //         },
                                //         CONFLUENT_URL),
                                .withChildConfigs(TlsConfigs.spec(CONFLUENT_ENCRYPTION_NAME_SPACE)),
                        (map, key) ->
                                SchemaRegistryProvider.CONFLUENT.equals(
                                        schemaRegistryProvider(map, key)),
                        SCHEMA_REGISTRY_PROVIDER)
                .withEnabledChildConfigs(
                        new ConfigsSpec("azureCredentials")
                                .add(AZURE_TENANT_ID, true, false, TEXT)
                                .add(AZURE_CLIENT_ID, true, false, TEXT)
                                .add(AZURE_CLIENT_SECRET, true, false, TEXT),
                        (map, key) ->
                                SchemaRegistryProvider.AZURE.equals(
                                        schemaRegistryProvider(map, key)),
                        SCHEMA_REGISTRY_PROVIDER);
    }

    static ConfigsSpec spec(String namespace) {
        return spec().withNamespace(namespace);
    }

    static SchemaRegistryProvider schemaRegistryProvider(Map<String, String> configs, String key) {
        return SchemaRegistryProvider.valueOf(
                configs.getOrDefault(key, DEFAULT_SCHEMA_REGISTRY_PROVIDER.toString()));
    }

    static String ns(String key) {
        return namespaced(NAME_SPACE, key);
    }

    static String cens(String key) {
        return namespaced(CONFLUENT_ENCRYPTION_NAME_SPACE, key);
    }

    static String cns(String key) {
        return namespaced(CONFLUENT_NAME_SPACE, key);
    }

    static String ans(String key) {
        return namespaced(AZURE_NAME_SPACE, key);
    }

    private SchemaRegistryConfigs() {}
}
