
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
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.AWS_MSK_IAM_CALLBACK_HANDLER_CLASS;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.AWS_MSK_IAM_CREDENTIAL_PROFILE_NAME;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.AWS_MSK_IAM_ROLE_ARN;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.AWS_MSK_IAM_ROLE_SESSION_NAME;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.AWS_MSK_IAM_STS_REGION;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.GSSAPI_KERBEROS_SERVICE_NAME;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.GSSAPI_KEY_TAB_ENABLE;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.GSSAPI_KEY_TAB_PATH;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.GSSAPI_PRINCIPAL;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.GSSAPI_STORE_KEY_ENABLE;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.GSSAPI_TICKET_CACHE_ENABLE;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.PASSWORD;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.SASL_MECHANISM;
import static com.lightstreamer.kafka.adapters.config.BrokerAuthenticationConfigs.USERNAME;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.BOOL;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.FILE;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType.TEXT;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.namespaced;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SaslMechanism;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfParameter;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;
import com.lightstreamer.kafka.common.config.ConfigException;

import org.apache.kafka.common.config.SaslConfigs;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;

class BrokerAuthenticationConfigsTest {

    private Path keyTabFile;

    @BeforeEach
    void before() throws IOException {
        // keyStoreFile = Files.createTempFile(adapterDir, "keystore", ".jks");
        keyTabFile = Files.createTempFile("keytabFile", ".keytab");
    }

    @AfterEach
    void after() throws IOException {
        Files.delete(keyTabFile);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldReturnConfigSpec(String ns) {
        ConfigsSpec configSpec = BrokerAuthenticationConfigs.spec(ns);

        String saslMechanismStr = namespaced(ns, SASL_MECHANISM);
        ConfParameter saslMechanism = configSpec.findParameter(saslMechanismStr);
        assertThat(saslMechanism.name()).isEqualTo(saslMechanismStr);
        assertThat(saslMechanism.required()).isFalse();
        assertThat(saslMechanism.multiple()).isFalse();
        assertThat(saslMechanism.mutable()).isTrue();
        assertThat(saslMechanism.defaultValue()).isEqualTo("PLAIN");
        assertThat(saslMechanism.type()).isEqualTo(ConfType.SASL_MECHANISM);

        String usernameStr = namespaced(ns, USERNAME);
        ConfParameter username = configSpec.findParameter(usernameStr);
        assertThat(username.name()).isEqualTo(usernameStr);
        assertThat(username.required()).isFalse();
        assertThat(username.multiple()).isFalse();
        assertThat(username.mutable()).isTrue();
        assertThat(username.defaultValue()).isNull();
        assertThat(username.type()).isEqualTo(TEXT);

        String passwordStr = namespaced(ns, PASSWORD);
        ConfParameter password = configSpec.findParameter(passwordStr);
        assertThat(password.name()).isEqualTo(passwordStr);
        assertThat(password.required()).isFalse();
        assertThat(password.multiple()).isFalse();
        assertThat(password.mutable()).isTrue();
        assertThat(password.defaultValue()).isNull();
        assertThat(password.type()).isEqualTo(TEXT);

        String useKeyTabEnableStr = namespaced(ns, GSSAPI_KEY_TAB_ENABLE);
        ConfParameter useKeyTab = configSpec.findParameter(useKeyTabEnableStr);
        assertThat(useKeyTab.name()).isEqualTo(useKeyTabEnableStr);
        assertThat(useKeyTab.required()).isFalse();
        assertThat(useKeyTab.multiple()).isFalse();
        assertThat(useKeyTab.mutable()).isTrue();
        assertThat(useKeyTab.defaultValue()).isEqualTo("false");
        assertThat(useKeyTab.type()).isEqualTo(BOOL);

        String storeKeyEnableStr = namespaced(ns, GSSAPI_STORE_KEY_ENABLE);
        ConfParameter storeKey = configSpec.findParameter(storeKeyEnableStr);
        assertThat(storeKey.name()).isEqualTo(storeKeyEnableStr);
        assertThat(storeKey.required()).isFalse();
        assertThat(storeKey.multiple()).isFalse();
        assertThat(storeKey.mutable()).isTrue();
        assertThat(storeKey.defaultValue()).isEqualTo("false");
        assertThat(storeKey.type()).isEqualTo(BOOL);

        String keyTabStr = namespaced(ns, GSSAPI_KEY_TAB_PATH);
        ConfParameter keyTab = configSpec.findParameter(keyTabStr);
        assertThat(keyTab.name()).isEqualTo(keyTabStr);
        assertThat(keyTab.required()).isFalse();
        assertThat(keyTab.multiple()).isFalse();
        assertThat(keyTab.mutable()).isTrue();
        assertThat(keyTab.defaultValue()).isNull();
        assertThat(keyTab.type()).isEqualTo(FILE);

        String principalStr = namespaced(ns, GSSAPI_PRINCIPAL);
        ConfParameter principal = configSpec.findParameter(principalStr);
        assertThat(principal.name()).isEqualTo(principalStr);
        assertThat(principal.required()).isFalse();
        assertThat(principal.multiple()).isFalse();
        assertThat(principal.mutable()).isTrue();
        assertThat(principal.defaultValue()).isNull();
        assertThat(principal.type()).isEqualTo(TEXT);

        String kerberosServiceNameStr = namespaced(ns, GSSAPI_KERBEROS_SERVICE_NAME);
        ConfParameter kerberosServiceName = configSpec.findParameter(kerberosServiceNameStr);
        assertThat(kerberosServiceName.name()).isEqualTo(kerberosServiceNameStr);
        assertThat(kerberosServiceName.required()).isTrue();
        assertThat(kerberosServiceName.multiple()).isFalse();
        assertThat(kerberosServiceName.mutable()).isTrue();
        assertThat(kerberosServiceName.defaultValue()).isNull();
        assertThat(kerberosServiceName.type()).isEqualTo(TEXT);

        ConfParameter useTicketCache =
                configSpec.findParameter(namespaced(ns, GSSAPI_TICKET_CACHE_ENABLE));
        String useTicketCacheStr = namespaced(ns, GSSAPI_TICKET_CACHE_ENABLE);
        assertThat(useTicketCache.name()).isEqualTo(useTicketCacheStr);
        assertThat(useTicketCache.required()).isFalse();
        assertThat(useTicketCache.multiple()).isFalse();
        assertThat(useTicketCache.mutable()).isTrue();
        assertThat(useTicketCache.defaultValue()).isEqualTo("false");
        assertThat(useTicketCache.type()).isEqualTo(BOOL);

        String awsMskIamCredentialProfileNameStr =
                namespaced(ns, AWS_MSK_IAM_CREDENTIAL_PROFILE_NAME);
        ConfParameter awsMskIamCredentialProfileName =
                configSpec.findParameter(awsMskIamCredentialProfileNameStr);
        assertThat(awsMskIamCredentialProfileName.name())
                .isEqualTo(awsMskIamCredentialProfileNameStr);
        assertThat(awsMskIamCredentialProfileName.required()).isFalse();
        assertThat(awsMskIamCredentialProfileName.multiple()).isFalse();
        assertThat(awsMskIamCredentialProfileName.mutable()).isTrue();
        assertThat(awsMskIamCredentialProfileName.defaultValue()).isNull();
        assertThat(awsMskIamCredentialProfileName.type()).isEqualTo(TEXT);

        String awsMskIamRoleArnStr = namespaced(ns, AWS_MSK_IAM_ROLE_ARN);
        ConfParameter awsMskIamRoleArn = configSpec.findParameter(awsMskIamRoleArnStr);
        assertThat(awsMskIamRoleArn.name()).isEqualTo(awsMskIamRoleArnStr);
        assertThat(awsMskIamRoleArn.required()).isFalse();
        assertThat(awsMskIamRoleArn.multiple()).isFalse();
        assertThat(awsMskIamRoleArn.mutable()).isTrue();
        assertThat(awsMskIamRoleArn.defaultValue()).isNull();
        assertThat(awsMskIamRoleArn.type()).isEqualTo(TEXT);

        String awsMskIamRoleSessionNameStr = namespaced(ns, AWS_MSK_IAM_ROLE_SESSION_NAME);
        ConfParameter awsMskIamRoleSessionName =
                configSpec.findParameter(awsMskIamRoleSessionNameStr);
        assertThat(awsMskIamRoleSessionName.name()).isEqualTo(awsMskIamRoleSessionNameStr);
        assertThat(awsMskIamRoleSessionName.required()).isFalse();
        assertThat(awsMskIamRoleSessionName.multiple()).isFalse();
        assertThat(awsMskIamRoleSessionName.mutable()).isTrue();
        assertThat(awsMskIamRoleSessionName.defaultValue()).isNull();
        assertThat(awsMskIamRoleSessionName.type()).isEqualTo(TEXT);

        String awsMskIamStsRegionStr = namespaced(ns, AWS_MSK_IAM_STS_REGION);
        ConfParameter awsMskIamStsRegion = configSpec.findParameter(awsMskIamStsRegionStr);
        assertThat(awsMskIamStsRegion.name()).isEqualTo(awsMskIamStsRegionStr);
        assertThat(awsMskIamStsRegion.required()).isFalse();
        assertThat(awsMskIamStsRegion.multiple()).isFalse();
        assertThat(awsMskIamStsRegion.mutable()).isTrue();
        assertThat(awsMskIamStsRegion.defaultValue()).isNull();
        assertThat(awsMskIamStsRegion.type()).isEqualTo(TEXT);
    }

    static AuthenticationConfig authenticationConfig(
            TestConfig config, String enableKey, String namespace) {
        if (namespace.isEmpty()) {
            // This enforces code coverage for the constructor without a namespace
            return new AuthenticationConfig(config, enableKey);
        }
        return new AuthenticationConfig(config, enableKey, namespace);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldNotAccessToAuthenticationSettings(String namespace) {
        String AUTH_ENABLE = "enable";
        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(
                                BrokerAuthenticationConfigs.spec(namespace), AUTH_ENABLE);

        configSpec.dump();
        AuthenticationConfig config =
                authenticationConfig(
                        new TestConfig(configSpec, Map.of(AUTH_ENABLE, "false")),
                        AUTH_ENABLE,
                        namespace);
        assertThat(config.isEnabled()).isEqualTo(false);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldSpecifyAuthenticationRequiredParametersWithDefaultPlain(String namespace) {
        String AUTH_ENABLE = "enable";
        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(
                                BrokerAuthenticationConfigs.spec(namespace), AUTH_ENABLE);

        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(AUTH_ENABLE, "true");
        updatedConfig.put(namespaced(namespace, SASL_MECHANISM), "invalid");
        ConfigException ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, SASL_MECHANISM)
                                + "]");

        // Restore default SASL/PLAIN mechanism so that subsequent checks verify username and
        // password validation
        updatedConfig.remove(namespaced(namespace, SASL_MECHANISM));
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo("Missing required parameter [" + namespaced(namespace, USERNAME) + "]");

        updatedConfig.put(namespaced(namespace, USERNAME), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, USERNAME)
                                + "]");

        updatedConfig.put(namespaced(namespace, USERNAME), "username");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo("Missing required parameter [" + namespaced(namespace, PASSWORD) + "]");

        updatedConfig.put(namespaced(namespace, PASSWORD), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, PASSWORD)
                                + "]");

        updatedConfig.put(namespaced(namespace, PASSWORD), "password");
        assertDoesNotThrow(
                () ->
                        authenticationConfig(
                                new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace));
    }

    static Stream<Arguments> authenticationRequiredParameters() {
        return List.of("SCRAM-SHA-256", "SCRAM-SHA-512").stream()
                .flatMap(
                        mechanism ->
                                List.of("", "ns").stream()
                                        .map(namespace -> Arguments.of(mechanism, namespace)));
    }

    @ParameterizedTest
    @MethodSource("authenticationRequiredParameters")
    void shouldSpecifyAuthenticationRequiredParametersWithSCRAM(
            String saslMechanism, String namespace) {
        String AUTH_ENABLE = "enable";
        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(
                                BrokerAuthenticationConfigs.spec(namespace), AUTH_ENABLE);

        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(AUTH_ENABLE, "true");
        updatedConfig.put(namespaced(namespace, SASL_MECHANISM), saslMechanism);

        ConfigException ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo("Missing required parameter [" + namespaced(namespace, USERNAME) + "]");

        updatedConfig.put(namespaced(namespace, USERNAME), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, USERNAME)
                                + "]");

        updatedConfig.put(namespaced(namespace, USERNAME), "username");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo("Missing required parameter [" + namespaced(namespace, PASSWORD) + "]");

        updatedConfig.put(namespaced(namespace, PASSWORD), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, PASSWORD)
                                + "]");

        updatedConfig.put(namespaced(namespace, PASSWORD), "password");
        assertDoesNotThrow(
                () ->
                        authenticationConfig(
                                new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldGetDefaultAuthenticationSettings(String namespace) {
        String AUTH_ENABLE = "enable";
        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(AUTH_ENABLE, "true");
        updatedConfig.put(namespaced(namespace, USERNAME), "sasl-username");
        updatedConfig.put(namespaced(namespace, PASSWORD), "sasl-password");

        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(
                                BrokerAuthenticationConfigs.spec(namespace), AUTH_ENABLE);

        AuthenticationConfig config =
                authenticationConfig(
                        new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace);

        Properties properties = config.properties();
        assertThat(properties)
                .containsExactly(
                        SaslConfigs.SASL_MECHANISM,
                        "PLAIN",
                        SaslConfigs.SASL_JAAS_CONFIG,
                        "org.apache.kafka.common.security.plain.PlainLoginModule required username='sasl-username' password='sasl-password';");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldOverrideAuthenticationSettings(String namespace) {
        // Sasl mechanisms under test
        List<SaslMechanism> mechanisms = List.of(SaslMechanism.SCRAM_256, SaslMechanism.SCRAM_512);

        for (boolean encrypted : List.of(true, false)) {
            String AUTH_ENABLE = "enable";
            Map<String, String> updatedConfig = new HashMap<>();
            updatedConfig.put(AUTH_ENABLE, "true");
            updatedConfig.put(namespaced(namespace, USERNAME), "sasl-username");
            updatedConfig.put(namespaced(namespace, PASSWORD), "sasl-password");
            // Test both encrypted and clear channels
            if (encrypted) {
                // updatedConfig.putAll(encryptionParameters());
            }
            for (SaslMechanism mechanism : mechanisms) {
                updatedConfig.put(namespaced(namespace, SASL_MECHANISM), mechanism.toString());

                ConfigsSpec configSpec =
                        new ConfigsSpec()
                                .add(AUTH_ENABLE, true, ConfType.BOOL)
                                .withEnabledChildConfigs(
                                        BrokerAuthenticationConfigs.spec(namespace), AUTH_ENABLE);

                AuthenticationConfig config =
                        authenticationConfig(
                                new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace);

                assertThat(config.isEnabled()).isTrue();

                Properties properties = config.properties();
                assertThat(properties)
                        .containsAtLeast(
                                // CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
                                // encrypted
                                //         ? SecurityProtocol.SASL_SSL.toString()
                                //         : SecurityProtocol.SASL_PLAINTEXT.toString(),
                                SaslConfigs.SASL_MECHANISM,
                                mechanism.toString(),
                                SaslConfigs.SASL_JAAS_CONFIG,
                                "org.apache.kafka.common.security.scram.ScramLoginModule required username='sasl-username' password='sasl-password';");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldOverrideAuthenticationSettingsWithIam(String namespace) {
        String AUTH_ENABLE = "enable";
        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(AUTH_ENABLE, "true");
        updatedConfig.put(namespaced(namespace, SASL_MECHANISM), "AWS_MSK_IAM");
        // updatedConfig.put(ENCRYPTION_ENABLE, "true");

        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(
                                BrokerAuthenticationConfigs.spec(namespace), AUTH_ENABLE);

        AuthenticationConfig config =
                authenticationConfig(
                        new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace);

        assertThat(config.isEnabled()).isTrue();

        Properties properties = config.properties();
        assertThat(properties)
                .containsExactly(
                        // CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
                        // SecurityProtocol.SASL_SSL.toString(),
                        SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS,
                        AWS_MSK_IAM_CALLBACK_HANDLER_CLASS,
                        SaslConfigs.SASL_MECHANISM,
                        "AWS_MSK_IAM",
                        SaslConfigs.SASL_JAAS_CONFIG,
                        "software.amazon.msk.auth.iam.IAMLoginModule required;");

        updatedConfig.put(namespaced(namespace, AWS_MSK_IAM_CREDENTIAL_PROFILE_NAME), "");

        ConfigException ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, AWS_MSK_IAM_CREDENTIAL_PROFILE_NAME)
                                + "]");

        updatedConfig.put(
                namespaced(namespace, AWS_MSK_IAM_CREDENTIAL_PROFILE_NAME), "profileName");

        config =
                authenticationConfig(
                        new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace);
        assertThat(config.isEnabled()).isTrue();
        // assertThat(config.authenticationMechanism()).isEqualTo(SaslMechanism.AWS_MSK_IAM);
        properties = config.properties();
        assertThat(properties)
                .containsExactly(
                        // CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
                        // SecurityProtocol.SASL_SSL.toString(),
                        SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS,
                        AWS_MSK_IAM_CALLBACK_HANDLER_CLASS,
                        SaslConfigs.SASL_MECHANISM,
                        "AWS_MSK_IAM",
                        SaslConfigs.SASL_JAAS_CONFIG,
                        "software.amazon.msk.auth.iam.IAMLoginModule required awsProfileName=\"profileName\";");

        updatedConfig.remove(namespaced(namespace, AWS_MSK_IAM_CREDENTIAL_PROFILE_NAME));

        updatedConfig.put(
                namespaced(namespace, AWS_MSK_IAM_ROLE_ARN),
                "arn:aws:iam::123456789012:role/roleName");

        config =
                authenticationConfig(
                        new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace);
        assertThat(config.properties())
                .containsExactly(
                        // CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
                        // SecurityProtocol.SASL_SSL.toString(),
                        SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS,
                        AWS_MSK_IAM_CALLBACK_HANDLER_CLASS,
                        SaslConfigs.SASL_MECHANISM,
                        "AWS_MSK_IAM",
                        SaslConfigs.SASL_JAAS_CONFIG,
                        "software.amazon.msk.auth.iam.IAMLoginModule required awsRoleArn=\"arn:aws:iam::123456789012:role/roleName\";");

        updatedConfig.put(namespaced(namespace, AWS_MSK_IAM_ROLE_SESSION_NAME), "sessionName");
        config =
                authenticationConfig(
                        new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace);
        assertThat(config.properties())
                .containsExactly(
                        // CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
                        // SecurityProtocol.SASL_SSL.toString(),
                        SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS,
                        AWS_MSK_IAM_CALLBACK_HANDLER_CLASS,
                        SaslConfigs.SASL_MECHANISM,
                        "AWS_MSK_IAM",
                        SaslConfigs.SASL_JAAS_CONFIG,
                        "software.amazon.msk.auth.iam.IAMLoginModule required awsRoleArn=\"arn:aws:iam::123456789012:role/roleName\" awsRoleSessionName=\"sessionName\";");

        updatedConfig.put(namespaced(namespace, AWS_MSK_IAM_STS_REGION), "us-west-2");
        config =
                authenticationConfig(
                        new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace);
        assertThat(config.properties())
                .containsExactly(
                        // CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
                        // SecurityProtocol.SASL_SSL.toString(),
                        SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS,
                        AWS_MSK_IAM_CALLBACK_HANDLER_CLASS,
                        SaslConfigs.SASL_MECHANISM,
                        "AWS_MSK_IAM",
                        SaslConfigs.SASL_JAAS_CONFIG,
                        "software.amazon.msk.auth.iam.IAMLoginModule required awsRoleArn=\"arn:aws:iam::123456789012:role/roleName\" awsRoleSessionName=\"sessionName\" awsStsRegion=\"us-west-2\";");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldSpecifyGssapiAuthenticationRequiredParameters(String namespace) {
        String AUTH_ENABLE = "enable";
        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(AUTH_ENABLE, "true");
        updatedConfig.put(namespaced(namespace, SASL_MECHANISM), "GSSAPI");

        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(
                                BrokerAuthenticationConfigs.spec(namespace), AUTH_ENABLE);

        ConfigException ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter ["
                                + namespaced(namespace, GSSAPI_KERBEROS_SERVICE_NAME)
                                + "]");

        updatedConfig.put(namespaced(namespace, GSSAPI_KERBEROS_SERVICE_NAME), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, GSSAPI_KERBEROS_SERVICE_NAME)
                                + "]");

        updatedConfig.put(namespaced(namespace, GSSAPI_KERBEROS_SERVICE_NAME), "kafka");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter ["
                                + namespaced(namespace, GSSAPI_PRINCIPAL)
                                + "]");

        updatedConfig.put(namespaced(namespace, GSSAPI_PRINCIPAL), "");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        namespace));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Specify a valid value for parameter ["
                                + namespaced(namespace, GSSAPI_PRINCIPAL)
                                + "]");

        updatedConfig.put(namespaced(namespace, GSSAPI_PRINCIPAL), "kafka-user");
        assertDoesNotThrow(
                () ->
                        authenticationConfig(
                                new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldGetDefaultGssapiAuthenticationSettings(String namespace) {
        String AUTH_ENABLE = "enable";
        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(AUTH_ENABLE, "true");
        updatedConfig.put(namespaced(namespace, SASL_MECHANISM), "GSSAPI");
        updatedConfig.put(namespaced(namespace, GSSAPI_PRINCIPAL), "kafka-user");
        updatedConfig.put(namespaced(namespace, GSSAPI_KERBEROS_SERVICE_NAME), "kafka");

        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(
                                BrokerAuthenticationConfigs.spec(namespace), AUTH_ENABLE);

        AuthenticationConfig config =
                authenticationConfig(
                        new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, namespace);

        Properties props = config.properties();
        assertThat(props)
                .containsExactly(
                        SaslConfigs.SASL_MECHANISM,
                        "GSSAPI",
                        SaslConfigs.SASL_KERBEROS_SERVICE_NAME,
                        "kafka",
                        SaslConfigs.SASL_JAAS_CONFIG,
                        "com.sun.security.auth.module.Krb5LoginModule required useKeyTab=false storeKey=false principal='kafka-user';");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "namespace"})
    void shouldOverrideGssapiAuthenticationSettings(String ns) {
        String AUTH_ENABLE = "enable";
        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(AUTH_ENABLE, "true");
        updatedConfig.put(namespaced(ns, SASL_MECHANISM), "GSSAPI");
        updatedConfig.put(namespaced(ns, GSSAPI_KERBEROS_SERVICE_NAME), "kafka");
        updatedConfig.put(namespaced(ns, GSSAPI_PRINCIPAL), "kafka-user");
        updatedConfig.put(namespaced(ns, GSSAPI_STORE_KEY_ENABLE), "true");
        updatedConfig.put(namespaced(ns, GSSAPI_KEY_TAB_ENABLE), "true");
        updatedConfig.put(
                namespaced(ns, GSSAPI_KEY_TAB_PATH), keyTabFile.toAbsolutePath().toString());

        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(BrokerAuthenticationConfigs.spec(ns), AUTH_ENABLE);

        AuthenticationConfig config =
                authenticationConfig(new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, ns);

        Properties props = config.properties();
        assertThat(props)
                .containsExactly(
                        SaslConfigs.SASL_MECHANISM,
                        "GSSAPI",
                        SaslConfigs.SASL_KERBEROS_SERVICE_NAME,
                        "kafka",
                        SaslConfigs.SASL_JAAS_CONFIG,
                        "com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true keyTab='"
                                + keyTabFile.toAbsolutePath()
                                + "' principal='kafka-user';");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "namespace"})
    void shouldOverrideGssapiAuthenticationSettingsWithTicketCache(String ns) {
        String AUTH_ENABLE = "enable";
        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(AUTH_ENABLE, "true");
        updatedConfig.put(namespaced(ns, SASL_MECHANISM), "GSSAPI");
        updatedConfig.put(namespaced(ns, GSSAPI_KERBEROS_SERVICE_NAME), "kafka");
        updatedConfig.put(namespaced(ns, GSSAPI_TICKET_CACHE_ENABLE), "true");
        updatedConfig.put(
                namespaced(ns, GSSAPI_KEY_TAB_PATH), keyTabFile.toAbsolutePath().toString());

        // The following settings should be ignored.
        updatedConfig.put(namespaced(ns, GSSAPI_PRINCIPAL), "kafka-user");
        updatedConfig.put(namespaced(ns, GSSAPI_STORE_KEY_ENABLE), "true");
        updatedConfig.put(namespaced(ns, GSSAPI_KEY_TAB_ENABLE), "true");

        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(BrokerAuthenticationConfigs.spec(ns), AUTH_ENABLE);

        AuthenticationConfig config =
                authenticationConfig(new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, ns);

        Properties props = config.properties();
        assertThat(props)
                .containsExactly(
                        SaslConfigs.SASL_MECHANISM,
                        "GSSAPI",
                        SaslConfigs.SASL_KERBEROS_SERVICE_NAME,
                        "kafka",
                        SaslConfigs.SASL_JAAS_CONFIG,
                        "com.sun.security.auth.module.Krb5LoginModule required useTicketCache=true;");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "namespace"})
    void shouldNotValidateWhenKeyTabIsNotSpecified(String ns) {
        String AUTH_ENABLE = "enable";
        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(AUTH_ENABLE, "true");
        updatedConfig.put(namespaced(ns, SASL_MECHANISM), "GSSAPI");
        updatedConfig.put(namespaced(ns, GSSAPI_PRINCIPAL), "kafka-user");
        updatedConfig.put(namespaced(ns, GSSAPI_KERBEROS_SERVICE_NAME), "kafka");
        updatedConfig.put(namespaced(ns, GSSAPI_KEY_TAB_ENABLE), "true");

        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(BrokerAuthenticationConfigs.spec(ns), AUTH_ENABLE);

        ConfigException ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        ns));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter [" + namespaced(ns, GSSAPI_KEY_TAB_PATH) + "]");

        updatedConfig.put(namespaced(ns, GSSAPI_KEY_TAB_PATH), "aFile");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        ns));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Not found file [aFile] specified in ["
                                + namespaced(ns, GSSAPI_KEY_TAB_PATH)
                                + "]");

        updatedConfig.put(
                namespaced(ns, GSSAPI_KEY_TAB_PATH), keyTabFile.toAbsolutePath().toString());
        assertDoesNotThrow(
                () ->
                        authenticationConfig(
                                new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, ns));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ns"})
    void shouldNotValidateWhenPrincipalIsNotSpecifiedAndNotUseTicketCache(String ns) {
        String AUTH_ENABLE = "enable";
        Map<String, String> updatedConfig = new HashMap<>();
        updatedConfig.put(AUTH_ENABLE, "true");
        updatedConfig.put(namespaced(ns, SASL_MECHANISM), "GSSAPI");
        updatedConfig.put(namespaced(ns, GSSAPI_PRINCIPAL), "kafka-user");
        updatedConfig.put(namespaced(ns, GSSAPI_KERBEROS_SERVICE_NAME), "kafka");
        updatedConfig.put(namespaced(ns, GSSAPI_KEY_TAB_ENABLE), "true");

        ConfigsSpec configSpec =
                new ConfigsSpec()
                        .add(AUTH_ENABLE, true, ConfType.BOOL)
                        .withEnabledChildConfigs(BrokerAuthenticationConfigs.spec(ns), AUTH_ENABLE);

        ConfigException ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        ns));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Missing required parameter [" + namespaced(ns, GSSAPI_KEY_TAB_PATH) + "]");

        updatedConfig.put(namespaced(ns, GSSAPI_KEY_TAB_PATH), "aFile");
        ce =
                assertThrows(
                        ConfigException.class,
                        () ->
                                authenticationConfig(
                                        new TestConfig(configSpec, updatedConfig),
                                        AUTH_ENABLE,
                                        ns));
        assertThat(ce)
                .hasMessageThat()
                .isEqualTo(
                        "Not found file [aFile] specified in ["
                                + namespaced(ns, GSSAPI_KEY_TAB_PATH)
                                + "]");

        updatedConfig.put(
                namespaced(ns, GSSAPI_KEY_TAB_PATH), keyTabFile.toAbsolutePath().toString());
        assertDoesNotThrow(
                () ->
                        authenticationConfig(
                                new TestConfig(configSpec, updatedConfig), AUTH_ENABLE, ns));
    }
}
