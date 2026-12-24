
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
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.CONFLUENT_HOSTNAME_VERIFICATION_ENABLE;
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.CONFLUENT_KEYSTORE_ENABLE;
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.CONFLUENT_KEYSTORE_PATH;
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.CONFLUENT_KEYSTORE_TYPE;
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.CONFLUENT_SSL_CIPHER_SUITES;
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.CONFLUENT_SSL_ENABLED_PROTOCOLS;
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.CONFLUENT_SSL_PROTOCOL;
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.CONFLUENT_TRUSTSTORE_PASSWORD;
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.CONFLUENT_TRUSTSTORE_PATH;
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.CONFLUENT_TRUSTSTORE_TYPE;
import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.SCHEMA_REGISTRY_PROVIDER;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SchemaRegistryProvider.CONFLUENT;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.URL;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.namespaced;

import static io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG;

import static org.apache.kafka.common.config.SslConfigs.SSL_ENABLED_PROTOCOLS_CONFIG;
import static org.apache.kafka.common.config.SslConfigs.SSL_PROTOCOL_CONFIG;
import static org.apache.kafka.common.config.SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SchemaRegistryProvider;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfParameter;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;
import com.lightstreamer.kafka.common.config.ConfigException;

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientConfig;

import org.apache.kafka.common.config.SslConfigs;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

class SchemaRegistryConfigsTest {

    private Path trustStoreFile;
    private Path keyStoreFile;

    @BeforeEach
    void before() throws IOException {
        trustStoreFile = Files.createTempFile("truststore", ".jks");
        keyStoreFile = Files.createTempFile("keystore", ".p12");
    }

    @AfterEach
    void after() throws IOException {
        Files.deleteIfExists(trustStoreFile);
        Files.deleteIfExists(keyStoreFile);
    }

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

        String schemaRegistryProviderStr = namespaced(namespace, SCHEMA_REGISTRY_PROVIDER);
        ConfParameter schemaRegistryProvider = configSpec.findParameter(schemaRegistryProviderStr);
        assertThat(schemaRegistryProvider.name()).isEqualTo(schemaRegistryProviderStr);
        assertThat(schemaRegistryProvider.required()).isTrue();
        assertThat(schemaRegistryProvider.multiple()).isFalse();
        assertThat(schemaRegistryProvider.mutable()).isTrue();
        assertThat(schemaRegistryProvider.defaultValue()).isEqualTo("CONFLUENT");
        assertThat(schemaRegistryProvider.type()).isEqualTo(ConfType.SCHEMA_REGISTRY_PROVIDER);

        String sslProtocolStr = namespaced(namespace, CONFLUENT_SSL_PROTOCOL);
        ConfParameter sslProtocol = configSpec.findParameter(sslProtocolStr);
        assertThat(sslProtocol.name()).isEqualTo(sslProtocolStr);
        assertThat(sslProtocol.required()).isFalse();
        assertThat(sslProtocol.multiple()).isFalse();
        assertThat(sslProtocol.mutable()).isTrue();
        assertThat(sslProtocol.defaultValue()).isEqualTo("TLSv1.3");
        assertThat(sslProtocol.type()).isEqualTo(ConfType.SSL_PROTOCOL);

        String trustStoreTypeStr = namespaced(namespace, CONFLUENT_TRUSTSTORE_TYPE);
        ConfParameter trustStoreType = configSpec.findParameter(trustStoreTypeStr);
        assertThat(trustStoreType.name()).isEqualTo(trustStoreTypeStr);
        assertThat(trustStoreType.required()).isFalse();
        assertThat(trustStoreType.multiple()).isFalse();
        assertThat(trustStoreType.mutable()).isTrue();
        assertThat(trustStoreType.defaultValue()).isEqualTo("PKCS12");
        assertThat(trustStoreType.type()).isEqualTo(ConfType.KEYSTORE_TYPE);

        String trustStorePathStr = namespaced(namespace, CONFLUENT_TRUSTSTORE_PATH);
        ConfParameter trustStorePath = configSpec.findParameter(trustStorePathStr);
        assertThat(trustStorePath.name()).isEqualTo(trustStorePathStr);
        assertThat(trustStorePath.required()).isFalse();
        assertThat(trustStorePath.multiple()).isFalse();
        assertThat(trustStorePath.mutable()).isTrue();
        assertThat(trustStorePath.defaultValue()).isNull();
        assertThat(trustStorePath.type()).isEqualTo(ConfType.FILE);

        String trustStorePasswordStr = namespaced(namespace, CONFLUENT_TRUSTSTORE_PASSWORD);
        ConfParameter trustStorePassword = configSpec.findParameter(trustStorePasswordStr);
        assertThat(trustStorePassword.name()).isEqualTo(trustStorePasswordStr);
        assertThat(trustStorePassword.required()).isFalse();
        assertThat(trustStorePassword.multiple()).isFalse();
        assertThat(trustStorePassword.mutable()).isTrue();
        assertThat(trustStorePassword.defaultValue()).isNull();
        assertThat(trustStorePassword.type()).isEqualTo(ConfType.TEXT);

        String enableHostNameVerificationStr =
                namespaced(namespace, CONFLUENT_HOSTNAME_VERIFICATION_ENABLE);
        ConfParameter enableHostNameVerification =
                configSpec.findParameter(enableHostNameVerificationStr);
        assertThat(enableHostNameVerification.name()).isEqualTo(enableHostNameVerificationStr);
        assertThat(enableHostNameVerification.required()).isFalse();
        assertThat(enableHostNameVerification.multiple()).isFalse();
        assertThat(enableHostNameVerification.mutable()).isTrue();
        assertThat(enableHostNameVerification.defaultValue()).isEqualTo("false");
        assertThat(enableHostNameVerification.type()).isEqualTo(ConfType.BOOL);

        String sslCipherSuitesStr = namespaced(namespace, CONFLUENT_SSL_CIPHER_SUITES);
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

        String keyStoreTypeStr = namespaced(namespace, CONFLUENT_KEYSTORE_TYPE);
        ConfParameter keyStoreType = configSpec.findParameter(keyStoreTypeStr);
        assertThat(keyStoreType.name()).isEqualTo(keyStoreTypeStr);
        assertThat(keyStoreType.required()).isFalse();
        assertThat(keyStoreType.multiple()).isFalse();
        assertThat(keyStoreType.mutable()).isTrue();
        assertThat(keyStoreType.defaultValue()).isEqualTo("PKCS12");
        assertThat(keyStoreType.type()).isEqualTo(ConfType.KEYSTORE_TYPE);

        String keystorePathStr = namespaced(namespace, CONFLUENT_KEYSTORE_PATH);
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

    static SchemaRegistryConfig<WithSchemaRegistryTestConfig> schemaRegistryConfig(
            WithSchemaRegistryTestConfig config, String namespace) {
        if (namespace.isEmpty()) {
            // This enforces code coverage for the constructor without a namespace
            return new SchemaRegistryConfig<>(config);
        }
        return new SchemaRegistryConfig<>(config, namespace);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldGetDefaultSchemaRegistrySettings(String namespace) {
        SchemaRegistryConfig<WithSchemaRegistryTestConfig> config =
                schemaRegistryConfig(
                        new WithSchemaRegistryTestConfig(
                                SchemaRegistryConfigs.spec(namespace),
                                Map.of(
                                        namespaced(namespace, SchemaRegistryConfigs.URL),
                                        "http://localhost:8080"),
                                true),
                        namespace);
        assertThat(config.schemaRegistryProvider()).isEqualTo(CONFLUENT);
        assertThat(config.schemaRegistryUrl()).isEqualTo("http://localhost:8080");
        assertThat(config.initProperties())
                .containsExactly(SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8080");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldGetDefaultConfluentSchemaRegistryEncryptionSettings(String namespace) {
        SchemaRegistryConfig<?> config =
                schemaRegistryConfig(
                        new WithSchemaRegistryTestConfig(
                                SchemaRegistryConfigs.spec(namespace),
                                Map.of(
                                        namespaced(namespace, SchemaRegistryConfigs.URL),
                                        "https://localhost:8080"),
                                true),
                        namespace);
        assertThat(config.schemaRegistryUrl()).isEqualTo("https://localhost:8080");
        assertThat(config.initProperties())
                .containsExactly(
                        SCHEMA_REGISTRY_URL_CONFIG,
                        "https://localhost:8080",
                        "schema.registry." + SSL_PROTOCOL_CONFIG,
                        "TLSv1.3",
                        "schema.registry." + SSL_ENABLED_PROTOCOLS_CONFIG,
                        "TLSv1.2,TLSv1.3",
                        "schema.registry." + SSL_TRUSTSTORE_TYPE_CONFIG,
                        "PKCS12",
                        "schema.registry."
                                + SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG,
                        "");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldOverrideConfluentSchemaRegistrySettings(String namespace) {
        Map<String, String> settings = new HashMap<>();

        // Test for missing URL parameter
        ConfigException ce =
                assertThrows(
                        ConfigException.class,
                        () -> {
                            schemaRegistryConfig(
                                    new WithSchemaRegistryTestConfig(
                                            SchemaRegistryConfigs.spec(namespace), settings, true),
                                    namespace);
                        });
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter ["
                                + namespaced(namespace, SchemaRegistryConfigs.URL)
                                + "]");

        // Test for wrong/empty URL parameter
        for (String wrongUrl : new String[] {"", "invalid-url"}) {
            settings.put(namespaced(namespace, SchemaRegistryConfigs.URL), wrongUrl);
            ce =
                    assertThrows(
                            ConfigException.class,
                            () ->
                                    schemaRegistryConfig(
                                            new WithSchemaRegistryTestConfig(
                                                    SchemaRegistryConfigs.spec(namespace),
                                                    settings,
                                                    true),
                                            namespace));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, SchemaRegistryConfigs.URL)
                                    + "]");
        }
        // Set a valid URL to proceed with further SSL tests
        settings.put(namespaced(namespace, SchemaRegistryConfigs.URL), "https://localhost:8080");

        // Test for wrong/empty provider parameter
        for (String wrongProvider : new String[] {"", "invalid-provider"}) {
            settings.put(namespaced(namespace, SCHEMA_REGISTRY_PROVIDER), wrongProvider);
            ce =
                    assertThrows(
                            ConfigException.class,
                            () -> {
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace);
                            });
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, SCHEMA_REGISTRY_PROVIDER)
                                    + "]");
        }
        // Set a valid provider to proceed with further SSL tests
        settings.put(namespaced(namespace, SCHEMA_REGISTRY_PROVIDER), "CONFLUENT");

        // Test for wrong/empty SSL_PROTOCOL
        for (String wrongProtocol : new String[] {"", "TLSv1.1"}) {
            settings.put(namespaced(namespace, CONFLUENT_SSL_PROTOCOL), wrongProtocol);
            ce =
                    assertThrows(
                            ConfigException.class,
                            () ->
                                    schemaRegistryConfig(
                                            new WithSchemaRegistryTestConfig(
                                                    SchemaRegistryConfigs.spec(namespace),
                                                    settings,
                                                    true),
                                            namespace));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, CONFLUENT_SSL_PROTOCOL)
                                    + "]");
        }
        // Override SSL_PROTOCOL with a non-default value
        settings.put(namespaced(namespace, CONFLUENT_SSL_PROTOCOL), "TLSv1.2");

        // Test for empty/wrong CONFLUENT_SSL_ENABLED_PROTOCOLS
        for (String wrongProtocols : new String[] {"", "TLSv1.1"}) {
            settings.put(namespaced(namespace, CONFLUENT_SSL_ENABLED_PROTOCOLS), wrongProtocols);
            ce =
                    assertThrows(
                            ConfigException.class,
                            () ->
                                    schemaRegistryConfig(
                                            new WithSchemaRegistryTestConfig(
                                                    SchemaRegistryConfigs.spec(namespace),
                                                    settings,
                                                    true),
                                            namespace));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, CONFLUENT_SSL_ENABLED_PROTOCOLS)
                                    + "]");
        }
        // Override SSL_ENABLED_PROTOCOLS with a non-default value
        settings.put(namespaced(namespace, CONFLUENT_SSL_ENABLED_PROTOCOLS), "TLSv1.2");

        // Test for empty SSL_CIPHER_SUITES
        settings.put(namespaced(namespace, CONFLUENT_SSL_CIPHER_SUITES), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, CONFLUENT_SSL_CIPHER_SUITES)
                                + "]");
        // Override SSL_CIPHER_SUITES with a non-empty (the default) value
        settings.put(
                namespaced(namespace, CONFLUENT_SSL_CIPHER_SUITES),
                "TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA,TLS_RSA_WITH_AES_256_CBC_SHA");

        // Test for empty/wrong ENABLE_HOSTNAME_VERIFICATION
        for (String invalidValue : new String[] {"", "invalid"}) {
            settings.put(
                    namespaced(namespace, CONFLUENT_HOSTNAME_VERIFICATION_ENABLE), invalidValue);
            ce =
                    assertThrows(
                            ConfigException.class,
                            () ->
                                    schemaRegistryConfig(
                                            new WithSchemaRegistryTestConfig(
                                                    SchemaRegistryConfigs.spec(namespace),
                                                    settings,
                                                    true),
                                            namespace));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, CONFLUENT_HOSTNAME_VERIFICATION_ENABLE)
                                    + "]");
        }
        // Override ENABLE_HOSTNAME_VERIFICATION with a non-default value
        settings.put(namespaced(namespace, CONFLUENT_HOSTNAME_VERIFICATION_ENABLE), "true");

        // Test for empty TRUSTSTORE_PATH
        settings.put(namespaced(namespace, CONFLUENT_TRUSTSTORE_PATH), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, CONFLUENT_TRUSTSTORE_PATH)
                                + "]");

        // Test for non-existent TRUSTSTORE_PATH
        settings.put(namespaced(namespace, CONFLUENT_TRUSTSTORE_PATH), "aFile");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Not found file [aFile] specified in ["
                                + namespaced(namespace, CONFLUENT_TRUSTSTORE_PATH)
                                + "]");

        // Override TRUSTSTORE_PATH with a valid file path
        settings.put(
                namespaced(namespace, CONFLUENT_TRUSTSTORE_PATH),
                trustStoreFile.toAbsolutePath().toString());

        // Test for empty/wrong TRUSTSTORE_TYPE
        for (String type : new String[] {"", "INVALID_TYPE"}) {
            settings.put(namespaced(namespace, CONFLUENT_TRUSTSTORE_TYPE), type);
            ce =
                    assertThrows(
                            ConfigException.class,
                            () ->
                                    schemaRegistryConfig(
                                            new WithSchemaRegistryTestConfig(
                                                    SchemaRegistryConfigs.spec(namespace),
                                                    settings,
                                                    true),
                                            namespace));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, CONFLUENT_TRUSTSTORE_TYPE)
                                    + "]");
        }
        // Override TRUSTSTORE_TYPE with a non-default valid type
        settings.put(namespaced(namespace, CONFLUENT_TRUSTSTORE_TYPE), "JKS");

        // Test for empty TRUSTSTORE_PASSWORD
        settings.put(namespaced(namespace, CONFLUENT_TRUSTSTORE_PASSWORD), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, CONFLUENT_TRUSTSTORE_PASSWORD)
                                + "]");
        // Override TRUSTSTORE_PASSWORD with a non-empty value
        settings.put(namespaced(namespace, CONFLUENT_TRUSTSTORE_PASSWORD), "truststore-password");

        // Test for empty/wrong CONFLUENT_KEYSTORE_ENABLE
        for (String value : new String[] {"", "invalid"}) {
            settings.put(namespaced(namespace, CONFLUENT_KEYSTORE_ENABLE), value);
            ce =
                    assertThrows(
                            ConfigException.class,
                            () ->
                                    schemaRegistryConfig(
                                            new WithSchemaRegistryTestConfig(
                                                    SchemaRegistryConfigs.spec(namespace),
                                                    settings,
                                                    true),
                                            namespace));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, CONFLUENT_KEYSTORE_ENABLE)
                                    + "]");
        }
        // Override CONFLUENT_KEYSTORE_ENABLE with a valid value
        settings.put(namespaced(namespace, CONFLUENT_KEYSTORE_ENABLE), "true");

        // Since CONFLUENT_KEYSTORE_ENABLE is now set to true, the next required parameter is
        // KEYSTORE_PATH
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter ["
                                + namespaced(namespace, CONFLUENT_KEYSTORE_PATH)
                                + "]");

        // Test for empty KEYSTORE_PATH
        settings.put(namespaced(namespace, CONFLUENT_KEYSTORE_PATH), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, CONFLUENT_KEYSTORE_PATH)
                                + "]");

        // Test for non-existent KEYSTORE_PATH
        settings.put(namespaced(namespace, CONFLUENT_KEYSTORE_PATH), "aFile");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Not found file [aFile] specified in ["
                                + namespaced(namespace, CONFLUENT_KEYSTORE_PATH)
                                + "]");

        // Override CONFLUENT_KEYSTORE_PATH with a valid path
        settings.put(
                namespaced(namespace, CONFLUENT_KEYSTORE_PATH),
                keyStoreFile.toAbsolutePath().toString());

        // Test for empty/wrong KEYSTORE_TYPE
        for (String type : new String[] {"", "INVALID_TYPE"}) {
            settings.put(namespaced(namespace, CONFLUENT_KEYSTORE_TYPE), type);
            ce =
                    assertThrows(
                            ConfigException.class,
                            () ->
                                    schemaRegistryConfig(
                                            new WithSchemaRegistryTestConfig(
                                                    SchemaRegistryConfigs.spec(namespace),
                                                    settings,
                                                    true),
                                            namespace));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, CONFLUENT_KEYSTORE_TYPE)
                                    + "]");
        }
        // Override CONFLUENT_KEYSTORE_TYPE with a non-default valid type
        settings.put(namespaced(namespace, CONFLUENT_KEYSTORE_TYPE), "JKS");

        // Test for empty CONFLUENT_KEYSTORE_PASSWORD
        settings.put(namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEYSTORE_PASSWORD), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(
                                        namespace,
                                        SchemaRegistryConfigs.CONFLUENT_KEYSTORE_PASSWORD)
                                + "]");
        // Override CONFLUENT_KEYSTORE_PASSWORD with a non-empty value
        settings.put(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEYSTORE_PASSWORD),
                "keystore-password");

        // Test for empty KEY_PASSWORD
        settings.put(namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEY_PASSWORD), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(
                                        namespace, SchemaRegistryConfigs.CONFLUENT_KEY_PASSWORD)
                                + "]");
        // Override CONFLUENT_KEY_PASSWORD with a non-empty value
        settings.put(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEY_PASSWORD),
                "key-password");

        // Override CONFLUENT_ENABLE_BASIC_AUTHENTICATION with a valid value
        settings.put(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_ENABLE_BASIC_AUTHENTICATION),
                "true");

        // Since CONFLUENT_ENABLE_BASIC_AUTHENTICATION is now set to true, credentials are now
        // required
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter ["
                                + namespaced(
                                        namespace,
                                        SchemaRegistryConfigs
                                                .CONFLUENT_BASIC_AUTHENTICATION_USER_NAME)
                                + "]");

        // Test for empty CONFLUENT_BASIC_AUTHENTICATION_USER_NAME
        settings.put(
                namespaced(
                        namespace, SchemaRegistryConfigs.CONFLUENT_BASIC_AUTHENTICATION_USER_NAME),
                "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(
                                        namespace,
                                        SchemaRegistryConfigs
                                                .CONFLUENT_BASIC_AUTHENTICATION_USER_NAME)
                                + "]");
        // Override the empty CONFLUENT_BASIC_AUTHENTICATION_USER_NAME with a valid value
        settings.put(
                namespaced(
                        namespace, SchemaRegistryConfigs.CONFLUENT_BASIC_AUTHENTICATION_USER_NAME),
                "user");

        // Test for missing CONFLUENT_BASIC_AUTHENTICATION_USER_PASSWORD
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter ["
                                + namespaced(
                                        namespace,
                                        SchemaRegistryConfigs
                                                .CONFLUENT_BASIC_AUTHENTICATION_USER_PASSWORD)
                                + "]");

        // Test for empty CONFLUENT_BASIC_AUTHENTICATION_USER_PASSWORD
        settings.put(
                namespaced(
                        namespace,
                        SchemaRegistryConfigs.CONFLUENT_BASIC_AUTHENTICATION_USER_PASSWORD),
                "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(
                                                SchemaRegistryConfigs.spec(namespace),
                                                settings,
                                                true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(
                                        namespace,
                                        SchemaRegistryConfigs
                                                .CONFLUENT_BASIC_AUTHENTICATION_USER_PASSWORD)
                                + "]");

        // Override with valid CONFLUENT_BASIC_AUTHENTICATION_USER_PASSWORD
        settings.put(
                namespaced(
                        namespace,
                        SchemaRegistryConfigs.CONFLUENT_BASIC_AUTHENTICATION_USER_PASSWORD),
                "password");

        SchemaRegistryConfig<?> config =
                schemaRegistryConfig(
                        new WithSchemaRegistryTestConfig(
                                SchemaRegistryConfigs.spec(namespace), settings, true),
                        namespace);

        assertThat(config.initProperties())
                .containsExactly(
                        SCHEMA_REGISTRY_URL_CONFIG,
                        "https://localhost:8080",
                        namespaced(
                                "schema.registry",
                                SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG),
                        "https",
                        namespaced("schema.registry", SslConfigs.SSL_PROTOCOL_CONFIG),
                        "TLSv1.2",
                        namespaced("schema.registry", SslConfigs.SSL_ENABLED_PROTOCOLS_CONFIG),
                        "TLSv1.2",
                        namespaced("schema.registry", SslConfigs.SSL_CIPHER_SUITES_CONFIG),
                        "TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA,TLS_RSA_WITH_AES_256_CBC_SHA",
                        namespaced("schema.registry", SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG),
                        trustStoreFile.toAbsolutePath().toString(),
                        namespaced("schema.registry", SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG),
                        "JKS",
                        namespaced("schema.registry", SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG),
                        "truststore-password",
                        namespaced("schema.registry", SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG),
                        keyStoreFile.toAbsolutePath().toString(),
                        namespaced("schema.registry", SslConfigs.SSL_KEYSTORE_TYPE_CONFIG),
                        "JKS",
                        namespaced("schema.registry", SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG),
                        "keystore-password",
                        namespaced("schema.registry", SslConfigs.SSL_KEY_PASSWORD_CONFIG),
                        "key-password",
                        SchemaRegistryClientConfig.BASIC_AUTH_CREDENTIALS_SOURCE,
                        "USER_INFO",
                        SchemaRegistryClientConfig.USER_INFO_CONFIG,
                        "user:password");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldGetAzureSchemaRegistrySettings(String namespace) {
        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(
                namespaced(namespace, SchemaRegistryConfigs.URL), "https://localhost:8081");

        ConfigsSpec spec = SchemaRegistryConfigs.spec(namespace);
        updatedConfig.put(
                namespaced(namespace, SCHEMA_REGISTRY_PROVIDER),
                SchemaRegistryProvider.AZURE.toString());
        ConfigException ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(spec, updatedConfig, true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter ["
                                + namespaced(namespace, SchemaRegistryConfigs.AZURE_TENANT_ID)
                                + "]");

        updatedConfig.put(namespaced(namespace, SchemaRegistryConfigs.AZURE_TENANT_ID), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(spec, updatedConfig, true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, SchemaRegistryConfigs.AZURE_TENANT_ID)
                                + "]");

        updatedConfig.put(
                namespaced(namespace, SchemaRegistryConfigs.AZURE_TENANT_ID),
                "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(spec, updatedConfig, true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter ["
                                + namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_ID)
                                + "]");

        updatedConfig.put(namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_ID), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(spec, updatedConfig, true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_ID)
                                + "]");
        // ConnectorConfig config = ConnectorConfig.newConfig(adapterDir.toFile(), updatedConfig);

        updatedConfig.put(
                namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_ID), "client-id");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(spec, updatedConfig, true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter ["
                                + namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_SECRET)
                                + "]");

        updatedConfig.put(namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_SECRET), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                schemaRegistryConfig(
                                        new WithSchemaRegistryTestConfig(spec, updatedConfig, true),
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_SECRET)
                                + "]");

        updatedConfig.put(
                namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_SECRET), "client-secret");
        SchemaRegistryConfig<?> config =
                schemaRegistryConfig(
                        new WithSchemaRegistryTestConfig(spec, updatedConfig, true), namespace);

        assertThat(config.schemaRegistryUrl()).isEqualTo("https://localhost:8081");
        assertThat(config.schemaRegistryProvider()).isEqualTo(SchemaRegistryProvider.AZURE);
        assertThat(config.azureTenantId()).isEqualTo("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        assertThat(config.azureClientId()).isEqualTo("client-id");
        assertThat(config.azureClientSecret()).isEqualTo("client-secret");
        assertThat(config.initProperties())
                .containsExactly(SCHEMA_REGISTRY_URL_CONFIG, "https://localhost:8081");
    }

    final class WithSchemaRegistryTestConfig extends AbstractConfig implements WithSchemaRegistry {

        private final boolean schemaRegistryEnabled;

        WithSchemaRegistryTestConfig(
                ConfigsSpec spec, Map<String, String> configs, boolean schemaRegistryEnabled) {
            super(spec, configs);
            this.schemaRegistryEnabled = schemaRegistryEnabled;
        }

        @Override
        public boolean isSchemaRegistryEnabled() {
            return schemaRegistryEnabled;
        }
    }
}
