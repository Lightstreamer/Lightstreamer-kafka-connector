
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

import static com.google.common.truth.Truth.assertThat;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.URL;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.namespaced;

import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfParameter;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SchemaRegistryConfigsTest {

    @ParameterizedTest
    @ValueSource(strings = {"", "namespace"})
    void shouldReturnConfigSpec(String namespace) {
        ConfigsSpec configSpec = SchemaRegistryConfigs.spec(namespace);

        String urlStr = namespaced(namespace, SchemaRegistryConfigs.URL);
        ConfParameter url = configSpec.findParameter(urlStr);
        assertThat(url.name()).isEqualTo(namespaced(namespace, SchemaRegistryConfigs.URL));
        assertThat(url.required()).isTrue();
        assertThat(url.multiple()).isFalse();
        assertThat(url.mutable()).isTrue();
        assertThat(url.defaultValue()).isNull();
        assertThat(url.type()).isEqualTo(URL);

        String schemaRegistryProviderStr =
                namespaced(namespace, SchemaRegistryConfigs.SCHEMA_REGISTRY_PROVIDER);
        ConfParameter schemaRegistryProvider = configSpec.findParameter(schemaRegistryProviderStr);
        assertThat(schemaRegistryProvider.name()).isEqualTo(schemaRegistryProviderStr);
        assertThat(schemaRegistryProvider.required()).isTrue();
        assertThat(schemaRegistryProvider.multiple()).isFalse();
        assertThat(schemaRegistryProvider.mutable()).isTrue();
        assertThat(schemaRegistryProvider.defaultValue()).isEqualTo("CONFLUENT");
        assertThat(schemaRegistryProvider.type()).isEqualTo(ConfType.SCHEMA_REGISTRY_PROVIDER);

        String sslProtocolStr = namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_PROTOCOL);
        ConfParameter sslProtocol = configSpec.findParameter(sslProtocolStr);
        assertThat(sslProtocol.name()).isEqualTo(sslProtocolStr);
        assertThat(sslProtocol.required()).isFalse();
        assertThat(sslProtocol.multiple()).isFalse();
        assertThat(sslProtocol.mutable()).isTrue();
        assertThat(sslProtocol.defaultValue()).isEqualTo("TLSv1.3");
        assertThat(sslProtocol.type()).isEqualTo(ConfType.SSL_PROTOCOL);

        String trustStoreTypeStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_TRUSTSTORE_TYPE);
        ConfParameter trustStoreType = configSpec.findParameter(trustStoreTypeStr);
        assertThat(trustStoreType.name()).isEqualTo(trustStoreTypeStr);
        assertThat(trustStoreType.required()).isFalse();
        assertThat(trustStoreType.multiple()).isFalse();
        assertThat(trustStoreType.mutable()).isTrue();
        assertThat(trustStoreType.defaultValue()).isEqualTo("PKCS12");
        assertThat(trustStoreType.type()).isEqualTo(ConfType.KEYSTORE_TYPE);

        String trustStorePathStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_TRUSTSTORE_PATH);
        ConfParameter trustStorePath = configSpec.findParameter(trustStorePathStr);
        assertThat(trustStorePath.name()).isEqualTo(trustStorePathStr);
        assertThat(trustStorePath.required()).isFalse();
        assertThat(trustStorePath.multiple()).isFalse();
        assertThat(trustStorePath.mutable()).isTrue();
        assertThat(trustStorePath.defaultValue()).isNull();
        assertThat(trustStorePath.type()).isEqualTo(ConfType.FILE);

        String trustStorePasswordStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_TRUSTSTORE_PASSWORD);
        ConfParameter trustStorePassword = configSpec.findParameter(trustStorePasswordStr);
        assertThat(trustStorePassword.name()).isEqualTo(trustStorePasswordStr);
        assertThat(trustStorePassword.required()).isFalse();
        assertThat(trustStorePassword.multiple()).isFalse();
        assertThat(trustStorePassword.mutable()).isTrue();
        assertThat(trustStorePassword.defaultValue()).isNull();
        assertThat(trustStorePassword.type()).isEqualTo(ConfType.TEXT);

        String enableHostNameVerificationStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_HOSTNAME_VERIFICATION_ENABLE);
        ConfParameter enableHostNameVerification =
                configSpec.findParameter(enableHostNameVerificationStr);
        assertThat(enableHostNameVerification.name()).isEqualTo(enableHostNameVerificationStr);
        assertThat(enableHostNameVerification.required()).isFalse();
        assertThat(enableHostNameVerification.multiple()).isFalse();
        assertThat(enableHostNameVerification.mutable()).isTrue();
        assertThat(enableHostNameVerification.defaultValue()).isEqualTo("false");
        assertThat(enableHostNameVerification.type()).isEqualTo(ConfType.BOOL);

        String sslCipherSuitesStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_CIPHER_SUITES);
        ConfParameter sslCipherSuites = configSpec.findParameter(sslCipherSuitesStr);
        assertThat(sslCipherSuites.name()).isEqualTo(sslCipherSuitesStr);
        assertThat(sslCipherSuites.required()).isFalse();
        assertThat(sslCipherSuites.multiple()).isFalse();
        assertThat(sslCipherSuites.mutable()).isTrue();
        assertThat(sslCipherSuites.defaultValue()).isNull();
        assertThat(sslCipherSuites.type()).isEqualTo(ConfType.TEXT_LIST);

        String sslProviderStr = namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_PROVIDER);
        ConfParameter sslProviders = configSpec.findParameter(sslProviderStr);
        assertThat(sslProviders.name()).isEqualTo(sslProviderStr);
        assertThat(sslProviders.required()).isFalse();
        assertThat(sslProviders.multiple()).isFalse();
        assertThat(sslProviders.mutable()).isTrue();
        assertThat(sslProviders.defaultValue()).isNull();
        assertThat(sslProviders.type()).isEqualTo(ConfType.TEXT);

        String sslEngineFactoryClassStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_ENGINE_FACTORY_CLASS);
        ConfParameter sslEngineFactoryClass = configSpec.findParameter(sslEngineFactoryClassStr);
        assertThat(sslEngineFactoryClass.name()).isEqualTo(sslEngineFactoryClassStr);
        assertThat(sslEngineFactoryClass.required()).isFalse();
        assertThat(sslEngineFactoryClass.multiple()).isFalse();
        assertThat(sslEngineFactoryClass.mutable()).isTrue();
        assertThat(sslEngineFactoryClass.defaultValue()).isNull();
        assertThat(sslEngineFactoryClass.type()).isEqualTo(ConfType.TEXT);

        String sslKeyManagerAlgorithmStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_KEYMANAGER_ALGORITHM);
        ConfParameter sslKeyManagerAlgorithm = configSpec.findParameter(sslKeyManagerAlgorithmStr);
        assertThat(sslKeyManagerAlgorithm.name()).isEqualTo(sslKeyManagerAlgorithmStr);
        assertThat(sslKeyManagerAlgorithm.required()).isFalse();
        assertThat(sslKeyManagerAlgorithm.multiple()).isFalse();
        assertThat(sslKeyManagerAlgorithm.mutable()).isTrue();
        assertThat(sslKeyManagerAlgorithm.defaultValue()).isNull();
        assertThat(sslKeyManagerAlgorithm.type()).isEqualTo(ConfType.TEXT);

        String sslSecureRandomImplementationStr =
                namespaced(
                        namespace,
                        SchemaRegistryConfigs.CONFLUENT_SSL_SECURE_RANDOM_IMPLEMENTATION);
        ConfParameter sslSecureRandomImplementation =
                configSpec.findParameter(sslSecureRandomImplementationStr);
        assertThat(sslSecureRandomImplementation.name())
                .isEqualTo(sslSecureRandomImplementationStr);
        assertThat(sslSecureRandomImplementation.required()).isFalse();
        assertThat(sslSecureRandomImplementation.multiple()).isFalse();
        assertThat(sslSecureRandomImplementation.mutable()).isTrue();
        assertThat(sslSecureRandomImplementation.defaultValue()).isNull();
        assertThat(sslSecureRandomImplementation.type()).isEqualTo(ConfType.TEXT);

        String sslTrustManagerAlgorithmStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_TRUSTMANAGER_ALGORITHM);
        ConfParameter sslTrustManagerAlgorithm =
                configSpec.findParameter(sslTrustManagerAlgorithmStr);
        assertThat(sslTrustManagerAlgorithm.name()).isEqualTo(sslTrustManagerAlgorithmStr);
        assertThat(sslTrustManagerAlgorithm.required()).isFalse();
        assertThat(sslTrustManagerAlgorithm.multiple()).isFalse();
        assertThat(sslTrustManagerAlgorithm.mutable()).isTrue();
        assertThat(sslTrustManagerAlgorithm.defaultValue()).isNull();
        assertThat(sslTrustManagerAlgorithm.type()).isEqualTo(ConfType.TEXT);

        String securityProvidersStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SECURITY_PROVIDERS);
        ConfParameter securityProviders = configSpec.findParameter(securityProvidersStr);
        assertThat(securityProviders.name()).isEqualTo(securityProvidersStr);
        assertThat(securityProviders.required()).isFalse();
        assertThat(securityProviders.multiple()).isFalse();
        assertThat(securityProviders.mutable()).isTrue();
        assertThat(securityProviders.defaultValue()).isNull();
        assertThat(securityProviders.type()).isEqualTo(ConfType.TEXT);

        String keyStoreTypeStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEYSTORE_TYPE);
        ConfParameter keyStoreType = configSpec.findParameter(keyStoreTypeStr);
        assertThat(keyStoreType.name()).isEqualTo(keyStoreTypeStr);
        assertThat(keyStoreType.required()).isFalse();
        assertThat(keyStoreType.multiple()).isFalse();
        assertThat(keyStoreType.mutable()).isTrue();
        assertThat(keyStoreType.defaultValue()).isEqualTo("PKCS12");
        assertThat(keyStoreType.type()).isEqualTo(ConfType.KEYSTORE_TYPE);

        String keystorePathStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEYSTORE_PATH);
        ConfParameter keystorePath = configSpec.findParameter(keystorePathStr);
        assertThat(keystorePath.name()).isEqualTo(keystorePathStr);
        assertThat(keystorePath.required()).isTrue();
        assertThat(keystorePath.multiple()).isFalse();
        assertThat(keystorePath.mutable()).isTrue();
        assertThat(keystorePath.defaultValue()).isNull();
        assertThat(keystorePath.type()).isEqualTo(ConfType.FILE);

        String keyStorePasswordStr =
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEYSTORE_PASSWORD);
        ConfParameter keystorePassword = configSpec.findParameter(keyStorePasswordStr);
        assertThat(keystorePassword.name()).isEqualTo(keyStorePasswordStr);
        assertThat(keystorePassword.required()).isFalse();
        assertThat(keystorePassword.multiple()).isFalse();
        assertThat(keystorePassword.mutable()).isTrue();
        assertThat(keystorePassword.defaultValue()).isNull();
        assertThat(keystorePassword.type()).isEqualTo(ConfType.TEXT);

        String keyPasswordStr = namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEY_PASSWORD);
        ConfParameter keyPassword = configSpec.findParameter(keyPasswordStr);
        assertThat(keyPassword.name()).isEqualTo(keyPasswordStr);
        assertThat(keyPassword.required()).isFalse();
        assertThat(keyPassword.multiple()).isFalse();
        assertThat(keyPassword.mutable()).isTrue();
        assertThat(keyPassword.defaultValue()).isNull();
        assertThat(keyPassword.type()).isEqualTo(ConfType.TEXT);

        String azureTenantIdStr = namespaced(namespace, SchemaRegistryConfigs.AZURE_TENANT_ID);
        ConfParameter azureTenantId = configSpec.findParameter(azureTenantIdStr);
        assertThat(azureTenantId.name()).isEqualTo(azureTenantIdStr);
        assertThat(azureTenantId.required()).isTrue();
        assertThat(azureTenantId.multiple()).isFalse();
        assertThat(azureTenantId.mutable()).isTrue();
        assertThat(azureTenantId.defaultValue()).isNull();
        assertThat(azureTenantId.type()).isEqualTo(ConfType.TEXT);

        String azureClientIdStr = namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_ID);
        ConfParameter azureClientId = configSpec.findParameter(azureClientIdStr);
        assertThat(azureClientId.name()).isEqualTo(azureClientIdStr);
        assertThat(azureClientId.required()).isTrue();
        assertThat(azureClientId.multiple()).isFalse();
        assertThat(azureClientId.mutable()).isTrue();
        assertThat(azureClientId.defaultValue()).isNull();
        assertThat(azureClientId.type()).isEqualTo(ConfType.TEXT);

        String azureClientSecretStr =
                namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_SECRET);
        ConfParameter azureClientSecret = configSpec.findParameter(azureClientSecretStr);
        assertThat(azureClientSecret.name()).isEqualTo(azureClientSecretStr);
        assertThat(azureClientSecret.required()).isTrue();
        assertThat(azureClientSecret.multiple()).isFalse();
        assertThat(azureClientSecret.mutable()).isTrue();
        assertThat(azureClientSecret.defaultValue()).isNull();
        assertThat(azureClientSecret.type()).isEqualTo(ConfType.TEXT);
    }
}
