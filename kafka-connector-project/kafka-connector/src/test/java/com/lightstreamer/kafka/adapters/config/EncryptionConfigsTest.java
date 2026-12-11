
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
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.namespaced;

import static org.junit.jupiter.api.Assertions.assertThrows;

import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfParameter;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;
import com.lightstreamer.kafka.common.config.ConfigException;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

class EncryptionConfigsTest {

    private Path trustStoreFile;
    private Path keyStoreFile;

    @BeforeEach
    void before() throws IOException {
        // adapterDir = Files.createTempDirectory("myadapter_dir");
        // avroKeySchemaFile = Files.createTempFile(adapterDir, "key-schema-", ".avsc");
        // avroValueSchemaFile = Files.createTempFile(adapterDir, "value-schema-", ".avsc");
        // protoKeySchemaFile = Files.createTempFile(adapterDir, "proto-key-schema-", ".desc");
        // protoValueSchemaFile = Files.createTempFile(adapterDir, "proto-value-schema-", ".desc");
        trustStoreFile = Files.createTempFile("truststore", ".jks");
        keyStoreFile = Files.createTempFile("keystore", ".p12");
        //         keyTabFile = Files.createTempFile(adapterDir, "keytabFile", ".keytab");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "namespace"})
    void shouldReturnConfigSpec(String namespace) {
        ConfigsSpec configSpec = EncryptionConfigs.spec(namespace);

        String sslProtocolStr = namespaced(namespace, EncryptionConfigs.SSL_PROTOCOL);
        ConfParameter sslProtocol = configSpec.findParameter(sslProtocolStr);
        assertThat(sslProtocol.name()).isEqualTo(sslProtocolStr);
        assertThat(sslProtocol.required()).isFalse();
        assertThat(sslProtocol.multiple()).isFalse();
        assertThat(sslProtocol.mutable()).isTrue();
        assertThat(sslProtocol.defaultValue()).isEqualTo("TLSv1.3");
        assertThat(sslProtocol.type()).isEqualTo(ConfType.SSL_PROTOCOL);

        String trustStoreTypeStr = namespaced(namespace, EncryptionConfigs.TRUSTSTORE_TYPE);
        ConfParameter trustStoreType = configSpec.findParameter(trustStoreTypeStr);
        assertThat(trustStoreType.name()).isEqualTo(trustStoreTypeStr);
        assertThat(trustStoreType.required()).isFalse();
        assertThat(trustStoreType.multiple()).isFalse();
        assertThat(trustStoreType.mutable()).isTrue();
        assertThat(trustStoreType.defaultValue()).isEqualTo("PKCS12");
        assertThat(trustStoreType.type()).isEqualTo(ConfType.KEYSTORE_TYPE);

        String trustStorePathStr = namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PATH);
        ConfParameter trustStorePath = configSpec.findParameter(trustStorePathStr);
        assertThat(trustStorePath.name()).isEqualTo(trustStorePathStr);
        assertThat(trustStorePath.required()).isFalse();
        assertThat(trustStorePath.multiple()).isFalse();
        assertThat(trustStorePath.mutable()).isTrue();
        assertThat(trustStorePath.defaultValue()).isNull();
        assertThat(trustStorePath.type()).isEqualTo(ConfType.FILE);

        String trustStorePasswordStr = namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PASSWORD);
        ConfParameter trustStorePassword = configSpec.findParameter(trustStorePasswordStr);
        assertThat(trustStorePassword.name()).isEqualTo(trustStorePasswordStr);
        assertThat(trustStorePassword.required()).isFalse();
        assertThat(trustStorePassword.multiple()).isFalse();
        assertThat(trustStorePassword.mutable()).isTrue();
        assertThat(trustStorePassword.defaultValue()).isNull();
        assertThat(trustStorePassword.type()).isEqualTo(ConfType.TEXT);

        String enableHostNameVerificationStr =
                namespaced(namespace, EncryptionConfigs.ENABLE_HOSTNAME_VERIFICATION);
        ConfParameter enableHostNameVerification =
                configSpec.findParameter(enableHostNameVerificationStr);
        assertThat(enableHostNameVerification.name()).isEqualTo(enableHostNameVerificationStr);
        assertThat(enableHostNameVerification.required()).isFalse();
        assertThat(enableHostNameVerification.multiple()).isFalse();
        assertThat(enableHostNameVerification.mutable()).isTrue();
        assertThat(enableHostNameVerification.defaultValue()).isEqualTo("false");
        assertThat(enableHostNameVerification.type()).isEqualTo(ConfType.BOOL);

        String sslCipherSuitesStr = namespaced(namespace, EncryptionConfigs.SSL_CIPHER_SUITES);
        ConfParameter sslCipherSuites = configSpec.findParameter(sslCipherSuitesStr);
        assertThat(sslCipherSuites.name()).isEqualTo(sslCipherSuitesStr);
        assertThat(sslCipherSuites.required()).isFalse();
        assertThat(sslCipherSuites.multiple()).isFalse();
        assertThat(sslCipherSuites.mutable()).isTrue();
        assertThat(sslCipherSuites.defaultValue()).isNull();
        assertThat(sslCipherSuites.type()).isEqualTo(ConfType.TEXT_LIST);

        String sslProviderStr = namespaced(namespace, EncryptionConfigs.SSL_PROVIDER);
        ConfParameter sslProviders = configSpec.findParameter(sslProviderStr);
        assertThat(sslProviders.name()).isEqualTo(sslProviderStr);
        assertThat(sslProviders.required()).isFalse();
        assertThat(sslProviders.multiple()).isFalse();
        assertThat(sslProviders.mutable()).isTrue();
        assertThat(sslProviders.defaultValue()).isNull();
        assertThat(sslProviders.type()).isEqualTo(ConfType.TEXT);

        String sslEngineFactoryClassStr =
                namespaced(namespace, EncryptionConfigs.SSL_ENGINE_FACTORY_CLASS);
        ConfParameter sslEngineFactoryClass = configSpec.findParameter(sslEngineFactoryClassStr);
        assertThat(sslEngineFactoryClass.name()).isEqualTo(sslEngineFactoryClassStr);
        assertThat(sslEngineFactoryClass.required()).isFalse();
        assertThat(sslEngineFactoryClass.multiple()).isFalse();
        assertThat(sslEngineFactoryClass.mutable()).isTrue();
        assertThat(sslEngineFactoryClass.defaultValue()).isNull();
        assertThat(sslEngineFactoryClass.type()).isEqualTo(ConfType.TEXT);

        String sslKeyManagerAlgorithmStr =
                namespaced(namespace, EncryptionConfigs.SSL_KEYMANAGER_ALGORITHM);
        ConfParameter sslKeyManagerAlgorithm = configSpec.findParameter(sslKeyManagerAlgorithmStr);
        assertThat(sslKeyManagerAlgorithm.name()).isEqualTo(sslKeyManagerAlgorithmStr);
        assertThat(sslKeyManagerAlgorithm.required()).isFalse();
        assertThat(sslKeyManagerAlgorithm.multiple()).isFalse();
        assertThat(sslKeyManagerAlgorithm.mutable()).isTrue();
        assertThat(sslKeyManagerAlgorithm.defaultValue()).isNull();
        assertThat(sslKeyManagerAlgorithm.type()).isEqualTo(ConfType.TEXT);

        String sslSecureRandomImplementationStr =
                namespaced(namespace, EncryptionConfigs.SSL_SECURE_RANDOM_IMPLEMENTATION);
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
                namespaced(namespace, EncryptionConfigs.SSL_TRUSTMANAGER_ALGORITHM);
        ConfParameter sslTrustManagerAlgorithm =
                configSpec.findParameter(sslTrustManagerAlgorithmStr);
        assertThat(sslTrustManagerAlgorithm.name()).isEqualTo(sslTrustManagerAlgorithmStr);
        assertThat(sslTrustManagerAlgorithm.required()).isFalse();
        assertThat(sslTrustManagerAlgorithm.multiple()).isFalse();
        assertThat(sslTrustManagerAlgorithm.mutable()).isTrue();
        assertThat(sslTrustManagerAlgorithm.defaultValue()).isNull();
        assertThat(sslTrustManagerAlgorithm.type()).isEqualTo(ConfType.TEXT);

        String securityProvidersStr = namespaced(namespace, EncryptionConfigs.SECURITY_PROVIDERS);
        ConfParameter securityProviders = configSpec.findParameter(securityProvidersStr);
        assertThat(securityProviders.name()).isEqualTo(securityProvidersStr);
        assertThat(securityProviders.required()).isFalse();
        assertThat(securityProviders.multiple()).isFalse();
        assertThat(securityProviders.mutable()).isTrue();
        assertThat(securityProviders.defaultValue()).isNull();
        assertThat(securityProviders.type()).isEqualTo(ConfType.TEXT);

        String keyStoreTypeStr = namespaced(namespace, EncryptionConfigs.KEYSTORE_TYPE);
        ConfParameter keyStoreType = configSpec.findParameter(keyStoreTypeStr);
        assertThat(keyStoreType.name()).isEqualTo(keyStoreTypeStr);
        assertThat(keyStoreType.required()).isFalse();
        assertThat(keyStoreType.multiple()).isFalse();
        assertThat(keyStoreType.mutable()).isTrue();
        assertThat(keyStoreType.defaultValue()).isEqualTo("PKCS12");
        assertThat(keyStoreType.type()).isEqualTo(ConfType.KEYSTORE_TYPE);

        String keystorePathStr = namespaced(namespace, EncryptionConfigs.KEYSTORE_PATH);
        ConfParameter keystorePath = configSpec.findParameter(keystorePathStr);
        assertThat(keystorePath.name()).isEqualTo(keystorePathStr);
        assertThat(keystorePath.required()).isTrue();
        assertThat(keystorePath.multiple()).isFalse();
        assertThat(keystorePath.mutable()).isTrue();
        assertThat(keystorePath.defaultValue()).isNull();
        assertThat(keystorePath.type()).isEqualTo(ConfType.FILE);

        String keystorePasswordStr = namespaced(namespace, EncryptionConfigs.KEYSTORE_PASSWORD);
        ConfParameter keystorePassword = configSpec.findParameter(keystorePasswordStr);
        assertThat(keystorePassword.name()).isEqualTo(keystorePasswordStr);
        assertThat(keystorePassword.required()).isFalse();
        assertThat(keystorePassword.multiple()).isFalse();
        assertThat(keystorePassword.mutable()).isTrue();
        assertThat(keystorePassword.defaultValue()).isNull();
        assertThat(keystorePassword.type()).isEqualTo(ConfType.TEXT);

        String keyPasswordStr = namespaced(namespace, EncryptionConfigs.KEY_PASSWORD);
        ConfParameter keyPassword = configSpec.findParameter(keyPasswordStr);
        assertThat(keyPassword.name()).isEqualTo(keyPasswordStr);
        assertThat(keyPassword.required()).isFalse();
        assertThat(keyPassword.multiple()).isFalse();
        assertThat(keyPassword.mutable()).isTrue();
        assertThat(keyPassword.defaultValue()).isNull();
        assertThat(keyPassword.type()).isEqualTo(ConfType.TEXT);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldNotAccessEncryptionSettings(String namespace) {
        String ENCRYPTION_ENABLE = "enable";
        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(ENCRYPTION_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(
                                EncryptionConfigs.spec(namespace), ENCRYPTION_ENABLE);

        configSpec.dump();
        TestConfig config = new TestConfig(configSpec, Map.of(ENCRYPTION_ENABLE, "false"));
        EncryptionConfig encryptionConfig =
                new EncryptionConfig(config, ENCRYPTION_ENABLE, namespace);
        assertThat(encryptionConfig.isEnabled()).isFalse();

        List<Executable> executables =
                List.of(
                        () -> encryptionConfig.isKeystoreEnabled(),
                        () -> encryptionConfig.enabledProtocolsAsStr(),
                        () -> encryptionConfig.sslProtocol(),
                        () -> encryptionConfig.truststoreType(),
                        () -> encryptionConfig.truststorePath(),
                        () -> encryptionConfig.truststorePassword(),
                        () -> encryptionConfig.isHostNameVerificationEnabled(),
                        () -> encryptionConfig.cipherSuitesAsStr(),
                        () -> encryptionConfig.sslProvider(),
                        () -> encryptionConfig.sslEngineFactoryClass(),
                        () -> encryptionConfig.sslSecureRandomImplementation(),
                        () -> encryptionConfig.sslTrustManagerAlgorithm(),
                        () -> encryptionConfig.securityProviders());
        for (Executable executable : executables) {
            ConfigException ce = assertThrows(ConfigException.class, executable);
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Encryption is not enabled. Check parameter [%s]"
                                    .formatted(ENCRYPTION_ENABLE));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldGetDefaultEncryptionSettings(String namespace) {
        String ENCRYPTION_ENABLE = "enable";
        String AUTHENTICATION_ENABLE = "AUTHENTICATION_ENABLE";
        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(ENCRYPTION_ENABLE, true, ConfType.BOOL)
                        .add(AUTHENTICATION_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(
                                EncryptionConfigs.spec(namespace), ENCRYPTION_ENABLE);

        TestConfig config =
                new TestConfig(
                        configSpec,
                        Map.of(ENCRYPTION_ENABLE, "true", AUTHENTICATION_ENABLE, "false"));
        configSpec.dump();

        EncryptionConfig encryptionConfig =
                new EncryptionConfig(config, ENCRYPTION_ENABLE, namespace);

        assertThat(encryptionConfig.isEnabled()).isTrue();
        assertThat(encryptionConfig.enabledProtocolsAsStr()).isEqualTo("TLSv1.2,TLSv1.3");
        assertThat(encryptionConfig.sslProtocol().toString()).isEqualTo("TLSv1.3");
        assertThat(encryptionConfig.truststoreType().toString()).isEqualTo("PKCS12");
        assertThat(encryptionConfig.truststorePassword()).isNull();
        assertThat(encryptionConfig.truststorePath()).isNull();
        assertThat(encryptionConfig.isHostNameVerificationEnabled()).isFalse();
        assertThat(encryptionConfig.cipherSuitesAsStr()).isNull();
        assertThat(encryptionConfig.sslProvider()).isNull();
        assertThat(encryptionConfig.isKeystoreEnabled()).isFalse();
        assertThat(encryptionConfig.sslEngineFactoryClass()).isNull();
        assertThat(encryptionConfig.sslSecureRandomImplementation()).isNull();
        assertThat(encryptionConfig.sslTrustManagerAlgorithm()).isNull();
        assertThat(encryptionConfig.securityProviders()).isNull();

        Properties props =
                EncryptionConfigs.addEncryption(
                        encryptionConfig,
                        new AuthenticationConfig(config, AUTHENTICATION_ENABLE, namespace));

        assertThat(props)
                .containsExactly(
                        CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
                        "SSL",
                        SslConfigs.SSL_PROTOCOL_CONFIG,
                        "TLSv1.3",
                        SslConfigs.SSL_ENABLED_PROTOCOLS_CONFIG,
                        "TLSv1.2,TLSv1.3",
                        SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG,
                        "PKCS12",
                        SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG,
                        "");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldOverrideEncryptionSettings(String namespace) {
        String ENCRYPTION_ENABLE = "enable";
        String AUTHENTICATION_ENABLE = "AUTHENTICATION_ENABLE";
        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(ENCRYPTION_ENABLE, true, ConfType.BOOL)
                        .add(AUTHENTICATION_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(
                                EncryptionConfigs.spec(namespace), ENCRYPTION_ENABLE);

        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(ENCRYPTION_ENABLE, "true");
        updatedConfig.put(AUTHENTICATION_ENABLE, "false");

        // Test for wrong/empty SSL_PROTOCOL
        for (String wrongProtocol : new String[] {"", "TLSv1.1"}) {
            updatedConfig.put(namespaced(namespace, EncryptionConfigs.SSL_PROTOCOL), wrongProtocol);
            ConfigException ce =
                    assertThrows(
                            ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, EncryptionConfigs.SSL_PROTOCOL)
                                    + "]");
        }
        // Override SSL_PROTOCOL with a non-default value
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.SSL_PROTOCOL), "TLSv1.2");

        // Test for empty/wrong SSL_ENABLED_PROTOCOLS
        for (String wrongProtocols : new String[] {"", "TLSv1.1"}) {
            updatedConfig.put(
                    namespaced(namespace, EncryptionConfigs.SSL_ENABLED_PROTOCOLS), wrongProtocols);
            ConfigException ce =
                    assertThrows(
                            ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, EncryptionConfigs.SSL_ENABLED_PROTOCOLS)
                                    + "]");
        }
        // Override SSL_ENABLED_PROTOCOLS with a non-default value
        updatedConfig.put(
                namespaced(namespace, EncryptionConfigs.SSL_ENABLED_PROTOCOLS), "TLSv1.3");

        // Test for empty SSL_CIPHER_SUITES
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.SSL_CIPHER_SUITES), "");
        ConfigException ce =
                assertThrows(
                        ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, EncryptionConfigs.SSL_CIPHER_SUITES)
                                + "]");
        // Override SSL_CIPHER_SUITES with a non-empty (the default)  value
        updatedConfig.put(
                namespaced(namespace, EncryptionConfigs.SSL_CIPHER_SUITES),
                "TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA,TLS_RSA_WITH_AES_256_CBC_SHA");

        // Test for empty/wrong ENABLE_HOSTNAME_VERIFICATION
        for (String invalidValue : new String[] {"", "invalid"}) {
            updatedConfig.put(
                    namespaced(namespace, EncryptionConfigs.ENABLE_HOSTNAME_VERIFICATION),
                    invalidValue);
            ce =
                    assertThrows(
                            ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(
                                            namespace,
                                            EncryptionConfigs.ENABLE_HOSTNAME_VERIFICATION)
                                    + "]");
        }
        // Override ENABLE_HOSTNAME_VERIFICATION with a non-default value
        updatedConfig.put(
                namespaced(namespace, EncryptionConfigs.ENABLE_HOSTNAME_VERIFICATION), "true");

        // Test for empty TRUSTSTORE_PATH
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PATH), "");
        ce = assertThrows(ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PATH)
                                + "]");
        // Test for non-existent TRUSTSTORE_PATH
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PATH), "aFile");
        ce = assertThrows(ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Not found file [aFile] specified in ["
                                + namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PATH)
                                + "]");

        // Override TRUSTSTORE_PATH with a valid file path
        updatedConfig.put(
                namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PATH),
                trustStoreFile.toAbsolutePath().toString());

        // Test for empty/wrong TRUSTSTORE_TYPE
        for (String type : new String[] {"", "INVALID_TYPE"}) {
            updatedConfig.put(namespaced(namespace, EncryptionConfigs.TRUSTSTORE_TYPE), type);
            ce =
                    assertThrows(
                            ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, EncryptionConfigs.TRUSTSTORE_TYPE)
                                    + "]");
        }
        // Override TRUSTSTORE_TYPE with a non-default valid type
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.TRUSTSTORE_TYPE), "JKS");

        // Test for empty TRUSTSTORE_PASSWORD
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PASSWORD), "");
        ce = assertThrows(ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PASSWORD)
                                + "]");
        // Override TRUSTSTORE_PASSWORD with a non-empty value
        updatedConfig.put(
                namespaced(namespace, EncryptionConfigs.TRUSTSTORE_PASSWORD), "trustore-password");

        // Test for empty/wrong ENABLE_MTLS
        for (String value : new String[] {"", "invalid"}) {
            updatedConfig.put(namespaced(namespace, EncryptionConfigs.ENABLE_MTLS), value);
            ce =
                    assertThrows(
                            ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, EncryptionConfigs.ENABLE_MTLS)
                                    + "]");
        }
        // Override ENABLE_MTLS with a valid value
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.ENABLE_MTLS), "true");

        // Since ENABLE_MTLS is now set to a valid value, the next required parameter is
        // KEYSTORE_PATH
        ce = assertThrows(ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter ["
                                + namespaced(namespace, EncryptionConfigs.KEYSTORE_PATH)
                                + "]");

        // Test for empty KEYSTORE_PATH
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.KEYSTORE_PATH), "");
        ce = assertThrows(ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, EncryptionConfigs.KEYSTORE_PATH)
                                + "]");
        // Test for non-existent KEYSTORE_PATH
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.KEYSTORE_PATH), "aFile");
        ce = assertThrows(ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Not found file [aFile] specified in ["
                                + namespaced(namespace, EncryptionConfigs.KEYSTORE_PATH)
                                + "]");
        // Override KEYSTORE_PATH with a valid path
        updatedConfig.put(
                namespaced(namespace, EncryptionConfigs.KEYSTORE_PATH),
                keyStoreFile.toAbsolutePath().toString());

        // Test for empty/wrong KEYSTORE_TYPE
        for (String type : new String[] {"", "INVALID_TYPE"}) {
            updatedConfig.put(namespaced(namespace, EncryptionConfigs.KEYSTORE_TYPE), type);
            ce =
                    assertThrows(
                            ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
            assertThat(ce)
                    .hasMessageThat()
                    .isEqualTo(
                            "Specify a valid value for parameter ["
                                    + namespaced(namespace, EncryptionConfigs.KEYSTORE_TYPE)
                                    + "]");
        }
        // Override KEYSTORE_TYPE with a non-default type
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.KEYSTORE_TYPE), "JKS");

        // Test for empty KEYSTORE_PASSWORD
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.KEYSTORE_PASSWORD), "");
        ce = assertThrows(ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, EncryptionConfigs.KEYSTORE_PASSWORD)
                                + "]");
        // Override KEYSTORE_PASSWORD with a non-empty value
        updatedConfig.put(
                namespaced(namespace, EncryptionConfigs.KEYSTORE_PASSWORD), "keystore-password");

        // Test for empty KEY_PASSWORD
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.KEY_PASSWORD), "");
        ce = assertThrows(ConfigException.class, () -> new TestConfig(configSpec, updatedConfig));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, EncryptionConfigs.KEY_PASSWORD)
                                + "]");
        // Override KEY_PASSWORD with a non-empty value
        updatedConfig.put(namespaced(namespace, EncryptionConfigs.KEY_PASSWORD), "key-password");

        TestConfig testConfig = new TestConfig(configSpec, updatedConfig);
        EncryptionConfig encryptionConfig =
                new EncryptionConfig(testConfig, ENCRYPTION_ENABLE, namespace);
        assertThat(encryptionConfig.isKeystoreEnabled()).isTrue();

        Properties props =
                EncryptionConfigs.addEncryption(
                        encryptionConfig,
                        new AuthenticationConfig(testConfig, AUTHENTICATION_ENABLE, namespace));

        assertThat(props)
                .containsExactly(
                        CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
                        "SSL",
                        SslConfigs.SSL_PROTOCOL_CONFIG,
                        "TLSv1.2",
                        SslConfigs.SSL_ENABLED_PROTOCOLS_CONFIG,
                        "TLSv1.3",
                        SslConfigs.SSL_CIPHER_SUITES_CONFIG,
                        "TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA,TLS_RSA_WITH_AES_256_CBC_SHA",
                        SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG,
                        trustStoreFile.toAbsolutePath().toString(),
                        SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG,
                        "JKS",
                        SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG,
                        "trustore-password",
                        SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG,
                        keyStoreFile.toAbsolutePath().toString(),
                        SslConfigs.SSL_KEYSTORE_TYPE_CONFIG,
                        "JKS",
                        SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG,
                        "keystore-password",
                        SslConfigs.SSL_KEY_PASSWORD_CONFIG,
                        "key-password");
    }
}
