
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

import com.lightstreamer.kafka.adapters.commons.NonNullKeyProperties;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.KeystoreType;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SecurityProtocol;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SslProtocol;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SecurityConfig;
import org.apache.kafka.common.config.SslConfigs;

import java.util.Properties;

public class EncryptionConfig {

    private final AbstractConfig parentConfig;
    private final String namespace;
    private final String enablingConfig;
    private final boolean authEnabled;
    private final Properties properties;

    EncryptionConfig(
            AbstractConfig parentConfig,
            String enablingConfig,
            boolean authEnabled,
            String namespace) {
        this.parentConfig = parentConfig;
        this.enablingConfig = enablingConfig;
        this.authEnabled = authEnabled;
        this.namespace = namespace;
        this.properties = initProperties();
    }

    EncryptionConfig(AbstractConfig parentConfig, String enablingConfig, boolean authEnabled) {
        this(parentConfig, enablingConfig, authEnabled, "");
    }

    private Properties initProperties() {
        NonNullKeyProperties props = new NonNullKeyProperties();
        SecurityProtocol protocol = SecurityProtocol.retrieve(isEnabled(), authEnabled);
        props.setProperty(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, protocol.toString());
        if (isEnabled()) {
            props.setProperty(SslConfigs.SSL_PROTOCOL_CONFIG, sslProtocol().toString());
            props.setProperty(SslConfigs.SSL_ENABLED_PROTOCOLS_CONFIG, enabledProtocolsAsStr());
            props.setProperty(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststorePath());
            props.setProperty(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, truststorePassword());
            props.setProperty(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, truststoreType().toString());

            if (!isHostNameVerificationEnabled()) {
                props.setProperty(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "");
            }
            props.setProperty(SslConfigs.SSL_CIPHER_SUITES_CONFIG, cipherSuitesAsStr());
            props.setProperty(SslConfigs.SSL_PROVIDER_CONFIG, sslProvider());
            props.setProperty(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, sslEngineFactoryClass());
            props.setProperty(
                    SslConfigs.SSL_SECURE_RANDOM_IMPLEMENTATION_CONFIG,
                    sslSecureRandomImplementation());
            props.setProperty(
                    SslConfigs.SSL_TRUSTMANAGER_ALGORITHM_CONFIG, sslTrustManagerAlgorithm());
            props.setProperty(SecurityConfig.SECURITY_PROVIDERS_CONFIG, securityProviders());

            if (isKeystoreEnabled()) {
                props.setProperty(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, keystorePath());
                props.setProperty(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, keystorePassword());
                props.setProperty(SslConfigs.SSL_KEY_PASSWORD_CONFIG, keyPassword());
                props.setProperty(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, keystoreType().toString());
            }
        }
        return props.unmodifiable();
    }

    public boolean isEnabled() {
        return parentConfig.getBoolean(enablingConfig);
    }

    public Properties properties() {
        return properties;
    }

    private String enabledProtocolsAsStr() {
        return parentConfig.get(
                namespaced(namespace, EncryptionConfigs.SSL_ENABLED_PROTOCOLS),
                ConfType.SSL_ENABLED_PROTOCOLS,
                false);
    }

    private SslProtocol sslProtocol() {
        return SslProtocol.fromName(
                parentConfig.get(
                        namespaced(namespace, EncryptionConfigs.SSL_PROTOCOL),
                        ConfType.SSL_PROTOCOL,
                        false));
    }

    private KeystoreType truststoreType() {
        return KeystoreType.valueOf(
                parentConfig.get(
                        namespaced(namespace, EncryptionConfigs.TRUSTSTORE_TYPE),
                        ConfType.KEYSTORE_TYPE,
                        false));
    }

    private String truststorePath() {
        return parentConfig.getFile(namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PATH));
    }

    private String truststorePassword() {
        return parentConfig.getText(namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PASSWORD));
    }

    private String cipherSuitesAsStr() {
        return parentConfig.get(
                namespaced(namespace, EncryptionConfigs.SSL_CIPHER_SUITES),
                ConfType.TEXT_LIST,
                false);
    }

    private String sslProvider() {
        return parentConfig.getText(namespaced(namespace, EncryptionConfigs.SSL_PROVIDER));
    }

    private boolean isHostNameVerificationEnabled() {
        return parentConfig.getBoolean(
                namespaced(namespace, EncryptionConfigs.ENABLE_HOSTNAME_VERIFICATION));
    }

    private KeystoreType keystoreType() {
        return KeystoreType.valueOf(
                parentConfig.get(
                        namespaced(namespace, EncryptionConfigs.KEYSTORE_TYPE),
                        ConfType.KEYSTORE_TYPE,
                        false));
    }

    private String keystorePath() {
        return parentConfig.getFile(namespaced(namespace, EncryptionConfigs.KEYSTORE_PATH));
    }

    private String keystorePassword() {
        return parentConfig.getText(namespaced(namespace, EncryptionConfigs.KEYSTORE_PASSWORD));
    }

    private String keyPassword() {
        return parentConfig.getText(namespaced(namespace, EncryptionConfigs.KEY_PASSWORD));
    }

    private boolean isKeystoreEnabled() {
        return parentConfig.getBoolean(namespaced(namespace, EncryptionConfigs.ENABLE_MTLS));
    }

    private String sslEngineFactoryClass() {
        return parentConfig.getText(
                namespaced(namespace, EncryptionConfigs.SSL_ENGINE_FACTORY_CLASS));
    }

    private String sslSecureRandomImplementation() {
        return parentConfig.getText(
                namespaced(namespace, EncryptionConfigs.SSL_SECURE_RANDOM_IMPLEMENTATION));
    }

    private String sslTrustManagerAlgorithm() {
        return parentConfig.getText(
                namespaced(namespace, EncryptionConfigs.SSL_TRUSTMANAGER_ALGORITHM));
    }

    private String securityProviders() {
        return parentConfig.getText(namespaced(namespace, EncryptionConfigs.SECURITY_PROVIDERS));
    }
}
