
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

import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.namespaced;

import com.lightstreamer.kafka.adapters.config.nested.KeystoreConfigs;
import com.lightstreamer.kafka.adapters.config.nested.TlsConfigs;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec;

public class EncryptionConfigs {

    public static final String NAME_SPACE = "encryption";

    public static final String SSL_PROTOCOL = ns(TlsConfigs.SSL_PROTOCOL);
    public static final String SSL_ENABLED_PROTOCOLS = ns(TlsConfigs.SSL_ENABLED_PROTOCOLS);
    public static final String SSL_CIPHER_SUITES = ns(TlsConfigs.SSL_CIPHER_SUITES);
    public static final String ENABLE_HOSTNAME_VERIFICATION =
            ns(TlsConfigs.HOSTNAME_VERIFICATION_ENABLE);

    public static final String TRUSTSTORE_PATH = ns(TlsConfigs.TRUSTSTORE_PATH);
    public static final String TRUSTSTORE_TYPE = ns(TlsConfigs.TRUSTSTORE_TYPE);
    public static final String TRUSTSTORE_PASSWORD = ns(TlsConfigs.TRUSTSTORE_PASSWORD);

    public static final String ENABLE_MTLS = ns(TlsConfigs.KEYSTORE_ENABLE);
    public static final String KEYSTORE_PATH = ns(KeystoreConfigs.KEYSTORE_PATH);
    public static final String KEYSTORE_TYPE = ns(KeystoreConfigs.KEYSTORE_TYPE);
    public static final String KEYSTORE_PASSWORD = ns(KeystoreConfigs.KEYSTORE_PASSWORD);
    public static final String KEY_PASSWORD = ns(KeystoreConfigs.KEY_PASSWORD);

    /* Hidden TLS configurations */
    public static final String SSL_PROVIDER = ns(TlsConfigs.SSL_PROVIDER);
    public static final String SSL_ENGINE_FACTORY_CLASS = ns(TlsConfigs.SSL_ENGINE_FACTORY_CLASS);
    public static final String SSL_KEYMANAGER_ALGORITHM = ns(TlsConfigs.SSL_KEYMANAGER_ALGORITHM);
    public static final String SSL_SECURE_RANDOM_IMPLEMENTATION =
            ns(TlsConfigs.SSL_SECURE_RANDOM_IMPLEMENTATION);
    public static final String SSL_TRUSTMANAGER_ALGORITHM =
            ns(TlsConfigs.SSL_TRUSTMANAGER_ALGORITHM);
    public static final String SECURITY_PROVIDERS = ns(TlsConfigs.SECURITY_PROVIDERS);

    private static String ns(String key) {
        return namespaced(NAME_SPACE, key);
    }

    static ConfigsSpec spec() {
        return TlsConfigs.spec(NAME_SPACE);
    }

    static ConfigsSpec spec(String namespace) {
        return spec().withNamespace(namespace);
    }

    private EncryptionConfigs() {}
}
