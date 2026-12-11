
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

package com.lightstreamer.kafka.adapters.config;

import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.namespaced;

import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.KeystoreType;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SslProtocol;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;
import com.lightstreamer.kafka.common.config.ConfigException;

public class EncryptionConfig {

    private final AbstractConfig parentConfig;
    private final String namespace;
    private final String enablingConfig;

    EncryptionConfig(AbstractConfig parentConfig, String enablingConfig, String namespace) {
        this.parentConfig = parentConfig;
        this.enablingConfig = enablingConfig;
        this.namespace = namespace;
    }

    EncryptionConfig(AbstractConfig parentConfig, String enablingConfig) {
        this(parentConfig, enablingConfig, "");
    }

    private void checkEncryptionEnabled() {
        if (!isEnabled()) {
            throw new ConfigException(
                    "Encryption is not enabled. Check parameter [%s]".formatted(enablingConfig));
        }
    }

    private void checkKeystoreEnabled() {
        if (!isKeystoreEnabled()) {
            throw new ConfigException(
                    "Key store is not enabled. Check parameter [%s]"
                            .formatted(namespaced(namespace, EncryptionConfigs.ENABLE_MTLS)));
        }
    }

    public String enabledProtocolsAsStr() {
        checkEncryptionEnabled();
        return parentConfig.get(
                namespaced(namespace, EncryptionConfigs.SSL_ENABLED_PROTOCOLS),
                ConfType.SSL_ENABLED_PROTOCOLS,
                false);
    }

    public SslProtocol sslProtocol() {
        checkEncryptionEnabled();
        return SslProtocol.fromName(
                parentConfig.get(
                        namespaced(namespace, EncryptionConfigs.SSL_PROTOCOL),
                        ConfType.SSL_PROTOCOL,
                        false));
    }

    public KeystoreType truststoreType() {
        checkEncryptionEnabled();
        return KeystoreType.valueOf(
                parentConfig.get(
                        namespaced(namespace, EncryptionConfigs.TRUSTSTORE_TYPE),
                        ConfType.KEYSTORE_TYPE,
                        false));
    }

    public String truststorePath() {
        checkEncryptionEnabled();
        return parentConfig.getFile(namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PATH));
    }

    public String truststorePassword() {
        checkEncryptionEnabled();
        return parentConfig.getText(namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PASSWORD));
    }

    public String cipherSuitesAsStr() {
        checkEncryptionEnabled();
        return parentConfig.get(
                namespaced(namespace, EncryptionConfigs.SSL_CIPHER_SUITES),
                ConfType.TEXT_LIST,
                false);
    }

    public String sslProvider() {
        checkEncryptionEnabled();
        return parentConfig.getText(namespaced(namespace, EncryptionConfigs.SSL_PROVIDER));
    }

    public boolean isHostNameVerificationEnabled() {
        checkEncryptionEnabled();
        return parentConfig.getBoolean(
                namespaced(namespace, EncryptionConfigs.ENABLE_HOSTNAME_VERIFICATION));
    }

    public KeystoreType keystoreType() {
        checkKeystoreEnabled();
        return KeystoreType.valueOf(
                parentConfig.get(
                        namespaced(namespace, EncryptionConfigs.KEYSTORE_TYPE),
                        ConfType.KEYSTORE_TYPE,
                        false));
    }

    public String keystorePath() {
        checkKeystoreEnabled();
        return parentConfig.getFile(namespaced(namespace, EncryptionConfigs.KEYSTORE_PATH));
    }

    public String keystorePassword() {
        checkKeystoreEnabled();
        return parentConfig.getText(namespaced(namespace, EncryptionConfigs.KEYSTORE_PASSWORD));
    }

    public String keyPassword() {
        checkKeystoreEnabled();
        return parentConfig.getText(namespaced(namespace, EncryptionConfigs.KEY_PASSWORD));
    }

    public boolean isKeystoreEnabled() {
        checkEncryptionEnabled();
        return parentConfig.getBoolean(namespaced(namespace, EncryptionConfigs.ENABLE_MTLS));
    }

    public boolean isEnabled() {
        return parentConfig.getBoolean(enablingConfig);
    }

    public String sslEngineFactoryClass() {
        checkEncryptionEnabled();
        return parentConfig.getText(
                namespaced(namespace, EncryptionConfigs.SSL_ENGINE_FACTORY_CLASS));
    }

    public String sslSecureRandomImplementation() {
        checkEncryptionEnabled();
        return parentConfig.getText(
                namespaced(namespace, EncryptionConfigs.SSL_SECURE_RANDOM_IMPLEMENTATION));
    }

    public String sslTrustManagerAlgorithm() {
        checkEncryptionEnabled();
        return parentConfig.getText(
                namespaced(namespace, EncryptionConfigs.SSL_TRUSTMANAGER_ALGORITHM));
    }

    public String securityProviders() {
        checkEncryptionEnabled();
        return parentConfig.getText(namespaced(namespace, EncryptionConfigs.SECURITY_PROVIDERS));
    }
}
