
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

import static com.lightstreamer.kafka.adapters.config.SchemaRegistryConfigs.ns;
import static com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.namespaced;

import com.lightstreamer.kafka.adapters.commons.NonNullKeyProperties;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.KeystoreType;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SchemaRegistryProvider;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SslProtocol;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;
import com.lightstreamer.kafka.common.config.ConfigException;

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientConfig;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;

import org.apache.kafka.common.config.SecurityConfig;
import org.apache.kafka.common.config.SslConfigs;

import java.util.Properties;

/**
 * View over the Schema Registry settings of a parent {@link Config}.
 *
 * <p>The parent configuration provides the raw parameter values, while this class exposes the typed
 * accessors needed by the deserializers and assembles the {@link Properties} to pass to the Schema
 * Registry client. All parameter keys are resolved under the namespace supplied at construction, so
 * that the same settings can be read from either the connector-level or the publisher-level
 * configuration.
 *
 * <p>Two providers are supported, as selected by {@link #schemaRegistryProvider()}:
 *
 * <ul>
 *   <li><strong>Confluent:</strong> the client properties include the registry URL plus, when the
 *       URL uses {@code https}, the TLS settings (truststore, optional keystore and related SSL
 *       options) and, when enabled, the basic authentication credentials.
 *   <li><strong>Azure:</strong> the client properties only carry the registry URL; the tenant,
 *       client id and client secret are exposed through the {@code azure*} accessors.
 * </ul>
 *
 * <p>When the Schema Registry is disabled in the parent configuration, {@link #properties()}
 * returns an empty, unmodifiable instance.
 *
 * @param <T> the type of the parent configuration
 * @see SchemaRegistryConfigs
 * @see WithSchemaRegistry
 */
public class SchemaRegistryConfig<T extends Config & WithSchemaRegistry> {

    private final T parent;
    private final String namespace;
    private final Properties properties;

    /**
     * Constructs a new {@code SchemaRegistryConfig} that reads the Schema Registry parameters of
     * the given parent configuration under the specified namespace.
     *
     * @param parent the parent configuration providing the raw parameter values
     * @param namespace the namespace prefixing every Schema Registry parameter key, or an empty
     *     string if the parameters are not namespaced
     * @throws ConfigException if a required parameter is missing or invalid
     */
    public SchemaRegistryConfig(T parent, String namespace) {
        this.parent = parent;
        this.namespace = namespace;
        this.properties = initProperties();
    }

    /**
     * Constructs a new {@code SchemaRegistryConfig} that reads the non-namespaced Schema Registry
     * parameters of the given parent configuration.
     *
     * @param parent the parent configuration providing the raw parameter values
     * @throws ConfigException if a required parameter is missing or invalid
     */
    public SchemaRegistryConfig(T parent) {
        this(parent, "");
    }

    /**
     * Returns the properties to pass to the Schema Registry client.
     *
     * @return an unmodifiable {@link Properties} instance, empty if the Schema Registry is disabled
     */
    public Properties properties() {
        return properties;
    }

    /**
     * Returns the URL of the Schema Registry.
     *
     * @return the Schema Registry URL
     */
    public String schemaRegistryUrl() {
        return parent.getUrl(namespaced(namespace, SchemaRegistryConfigs.URL));
    }

    /**
     * Returns the configured Schema Registry provider.
     *
     * @return the {@link SchemaRegistryProvider}
     */
    public SchemaRegistryProvider schemaRegistryProvider() {
        return SchemaRegistryProvider.valueOf(
                parent.get(
                        namespaced(namespace, SchemaRegistryConfigs.SCHEMA_REGISTRY_PROVIDER),
                        ConfType.SCHEMA_REGISTRY_PROVIDER,
                        false));
    }

    /**
     * Checks whether the Azure Schema Registry provider is configured.
     *
     * @return {@code true} if the provider is {@link SchemaRegistryProvider#AZURE}, {@code false}
     *     otherwise
     */
    public boolean isAzureEnabled() {
        return SchemaRegistryProvider.AZURE.equals(schemaRegistryProvider());
    }

    private boolean isConfluentEnabled() {
        return SchemaRegistryProvider.CONFLUENT.equals(schemaRegistryProvider());
    }

    /**
     * Returns the Azure tenant id used to authenticate against the Azure Schema Registry.
     *
     * @return the Azure tenant id, or {@code null} if not set
     */
    public String azureTenantId() {
        return parent.getText(namespaced(namespace, SchemaRegistryConfigs.AZURE_TENANT_ID));
    }

    /**
     * Returns the Azure client id used to authenticate against the Azure Schema Registry.
     *
     * @return the Azure client id, or {@code null} if not set
     */
    public String azureClientId() {
        return parent.getText(namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_ID));
    }

    /**
     * Returns the Azure client secret used to authenticate against the Azure Schema Registry.
     *
     * @return the Azure client secret, or {@code null} if not set
     */
    public String azureClientSecret() {
        return parent.getText(namespaced(namespace, SchemaRegistryConfigs.AZURE_CLIENT_SECRET));
    }

    Properties initProperties() {
        NonNullKeyProperties props = new NonNullKeyProperties();
        if (!parent.isSchemaRegistryEnabled()) {
            return props.unmodifiable();
        }

        props.setProperty(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl());

        if (isConfluentEnabled()) {
            if (isConfluentEncryptionEnabled()) {
                props.setProperty(
                        ns(SslConfigs.SSL_PROTOCOL_CONFIG), confluentSslProtocol().toString());
                props.setProperty(
                        ns(SslConfigs.SSL_ENABLED_PROTOCOLS_CONFIG),
                        confluentEnabledProtocolsAsStr());
                props.setProperty(
                        ns(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG),
                        confluentTruststoreType().toString());
                props.setProperty(
                        ns(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG), confluentTruststorePath());
                props.setProperty(
                        ns(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG),
                        confluentTruststorePassword());
                // Unlike the Kafka clients, the Confluent Schema Registry client does not verify
                // the hostname when the property is missing: it must be explicitly set to enable
                // it.
                props.setProperty(
                        ns(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG),
                        isConfluentHostNameVerificationEnabled()
                                ? SslConfigs.DEFAULT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM
                                : "");
                props.setProperty(
                        ns(SslConfigs.SSL_CIPHER_SUITES_CONFIG), confluentCipherSuitesAsStr());
                props.setProperty(ns(SslConfigs.SSL_PROVIDER_CONFIG), confluentSslProvider());
                props.setProperty(
                        ns(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG),
                        confluentSslEngineFactoryClass());
                props.setProperty(
                        ns(SslConfigs.SSL_SECURE_RANDOM_IMPLEMENTATION_CONFIG),
                        confluentSslSecureRandomImplementation());
                props.setProperty(
                        ns(SslConfigs.SSL_TRUSTMANAGER_ALGORITHM_CONFIG),
                        confluentSslTrustManagerAlgorithm());
                props.setProperty(
                        ns(SecurityConfig.SECURITY_PROVIDERS_CONFIG), confluentSecurityProviders());

                if (isConfluentKeystoreEnabled()) {
                    props.setProperty(
                            ns(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG),
                            confluentKeystoreType().toString());
                    props.setProperty(
                            ns(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG),
                            confluentKeystorePassword());
                    props.setProperty(
                            ns(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG), confluentKeystorePath());
                    props.setProperty(
                            ns(SslConfigs.SSL_KEY_PASSWORD_CONFIG), confluentKeyPassword());
                }
            }

            if (isConfluentBasicAuthenticationEnabled()) {
                props.setProperty(
                        SchemaRegistryClientConfig.BASIC_AUTH_CREDENTIALS_SOURCE, "USER_INFO");
                props.setProperty(
                        SchemaRegistryClientConfig.USER_INFO_CONFIG,
                        "%s:%s"
                                .formatted(
                                        confluentBasicAuthenticationUserName(),
                                        confluentBasicAuthenticationPassword()));
            }
        }
        return props.unmodifiable();
    }

    private boolean isConfluentEncryptionEnabled() {
        return schemaRegistryUrl().startsWith("https");
    }

    private String confluentEnabledProtocolsAsStr() {
        return parent.get(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_ENABLED_PROTOCOLS),
                ConfType.SSL_ENABLED_PROTOCOLS,
                false);
    }

    private SslProtocol confluentSslProtocol() {
        return SslProtocol.fromName(
                parent.get(
                        namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_PROTOCOL),
                        ConfType.SSL_PROTOCOL,
                        false));
    }

    private KeystoreType confluentTruststoreType() {
        return KeystoreType.valueOf(
                parent.get(
                        namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_TRUSTSTORE_TYPE),
                        ConfType.KEYSTORE_TYPE,
                        false));
    }

    private String confluentTruststorePath() {
        return parent.getFile(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_TRUSTSTORE_PATH));
    }

    private String confluentTruststorePassword() {
        boolean isRequired = confluentTruststorePath() != null;
        return parent.getText(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_TRUSTSTORE_PASSWORD),
                isRequired);
    }

    private String confluentCipherSuitesAsStr() {
        return parent.get(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_CIPHER_SUITES),
                ConfType.TEXT_LIST,
                false);
    }

    private String confluentSslProvider() {
        return parent.getText(namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_PROVIDER));
    }

    private boolean isConfluentHostNameVerificationEnabled() {
        return parent.getBoolean(
                namespaced(
                        namespace, SchemaRegistryConfigs.CONFLUENT_HOSTNAME_VERIFICATION_ENABLE));
    }

    private String confluentSslEngineFactoryClass() {
        return parent.getText(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_ENGINE_FACTORY_CLASS));
    }

    private String confluentSslSecureRandomImplementation() {
        return parent.getText(
                namespaced(
                        namespace,
                        SchemaRegistryConfigs.CONFLUENT_SSL_SECURE_RANDOM_IMPLEMENTATION));
    }

    private String confluentSslTrustManagerAlgorithm() {
        return parent.getText(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SSL_TRUSTMANAGER_ALGORITHM));
    }

    private String confluentSecurityProviders() {
        return parent.getText(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_SECURITY_PROVIDERS));
    }

    private boolean isConfluentKeystoreEnabled() {
        return parent.getBoolean(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEYSTORE_ENABLE));
    }

    private void checkConfluentKeystoreEnabled() {
        if (!isConfluentKeystoreEnabled()) {
            throw new ConfigException(
                    "Parameter [%s] is not enabled"
                            .formatted(SchemaRegistryConfigs.CONFLUENT_KEYSTORE_ENABLE));
        }
    }

    private KeystoreType confluentKeystoreType() {
        return KeystoreType.valueOf(
                parent.get(
                        namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEYSTORE_TYPE),
                        ConfType.KEYSTORE_TYPE,
                        false));
    }

    private String confluentKeystorePath() {
        return parent.getFile(namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEYSTORE_PATH));
    }

    private String confluentKeystorePassword() {
        return parent.getText(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEYSTORE_PASSWORD));
    }

    private String confluentKeyPassword() {
        checkConfluentKeystoreEnabled();
        return parent.getText(namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_KEY_PASSWORD));
    }

    private boolean isConfluentBasicAuthenticationEnabled() {
        return parent.getBoolean(
                namespaced(namespace, SchemaRegistryConfigs.CONFLUENT_ENABLE_BASIC_AUTHENTICATION));
    }

    private String confluentBasicAuthenticationUserName() {
        return parent.getText(
                namespaced(
                        namespace, SchemaRegistryConfigs.CONFLUENT_BASIC_AUTHENTICATION_USER_NAME));
    }

    private String confluentBasicAuthenticationPassword() {
        return parent.getText(
                namespaced(
                        namespace,
                        SchemaRegistryConfigs.CONFLUENT_BASIC_AUTHENTICATION_USER_PASSWORD));
    }
}
