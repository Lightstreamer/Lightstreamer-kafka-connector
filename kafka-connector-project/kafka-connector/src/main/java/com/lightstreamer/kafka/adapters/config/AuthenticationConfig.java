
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

import com.lightstreamer.kafka.adapters.commons.NonNullKeyProperties;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SaslMechanism;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec.ConfType;

import org.apache.kafka.common.config.SaslConfigs;

import java.util.Objects;
import java.util.Properties;

public class AuthenticationConfig {

    private final AbstractConfig parentConfig;
    private final String namespace;
    private final String enablingConfig;
    private final Properties properties;

    AuthenticationConfig(AbstractConfig parentConfig, String enablingConfig, String namespace) {
        this.parentConfig = parentConfig;
        this.enablingConfig = enablingConfig;
        this.namespace = namespace;
        properties = initProps();
    }

    AuthenticationConfig(AbstractConfig parentConfig, String enablingConfig) {
        this(parentConfig, enablingConfig, "");
    }

    public Properties properties() {
        return properties;
    }

    private Properties initProps() {
        NonNullKeyProperties props = new NonNullKeyProperties();
        if (isEnabled()) {
            SaslMechanism mechanism = authenticationMechanism();
            props.setProperty(SaslConfigs.SASL_MECHANISM, mechanism.toString());
            props.setProperty(SaslConfigs.SASL_JAAS_CONFIG, jaasConfig().build());
            if (isGssapiEnabled()) {
                props.setProperty(
                        SaslConfigs.SASL_KERBEROS_SERVICE_NAME, gssapiKerberosServiceName());
            }
            if (isAwsMskIamEnabled()) {
                props.setProperty(
                        SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS,
                        BrokerAuthenticationConfigs.AWS_MSK_IAM_CALLBACK_HANDLER_CLASS);
            }
        }
        return props.unmodifiable();
    }

    private JaasConfig jaasConfig() {
        return switch (authenticationMechanism()) {
            case PLAIN, SCRAM_256, SCRAM_512 ->
                    new Jaas(authenticationMechanism())
                            .withUsername(authenticationUsername())
                            .withPassword(authenticationPassword());
            case GSSAPI ->
                    new GssapiJaas()
                            .storeKey(gssapiStoreKey())
                            .useKeyTab(gssapiUseKeyTab())
                            .keyTab(gssapiKeyTab())
                            .useTicketCache(gssapiUseTicketCache())
                            .principal(gssapiPrincipal());
            case AWS_MSK_IAM ->
                    new AwsMskIamJaas()
                            .withCredentialProfileName(awsMskIamCredentialProfileName())
                            .withRoleArn(awsMskIamRoleArn())
                            .withRoleSessionName(awsMskIamRoleSessionName())
                            .withStsRegion(awsMskIamStsRegion());
        };
    }

    private abstract static class JaasConfig {

        private final SaslMechanism mechanism;

        JaasConfig(SaslMechanism mechanism) {
            this.mechanism = mechanism;
        }

        public String build() {
            StringBuilder sb = new StringBuilder(mechanism.loginModule());
            sb.append(" required");
            doBuild(sb);
            sb.append(";");
            return sb.toString();
        }

        protected abstract void doBuild(StringBuilder sb);
    }

    private static class Jaas extends JaasConfig {

        private String username;

        private String password;

        public Jaas(SaslMechanism mechanism) {
            super(mechanism);
        }

        public Jaas withUsername(String username) {
            this.username = username;
            return this;
        }

        public Jaas withPassword(String password) {
            this.password = password;
            return this;
        }

        protected void doBuild(StringBuilder sb) {
            Objects.requireNonNull(username);
            Objects.requireNonNull(password);
            sb.append(String.format(" username='%s' password='%s'", username, password));
        }
    }

    private static class GssapiJaas extends JaasConfig {

        GssapiJaas() {
            super(SaslMechanism.GSSAPI);
        }

        private boolean useKeyTab;

        private boolean storeKey;

        private String keyTab;

        private String principal;

        private boolean useTicketCache;

        GssapiJaas useKeyTab(boolean useKeyTab) {
            this.useKeyTab = useKeyTab;
            return this;
        }

        GssapiJaas storeKey(boolean storeKey) {
            this.storeKey = storeKey;
            return this;
        }

        GssapiJaas keyTab(String keyTab) {
            this.keyTab = keyTab;
            return this;
        }

        GssapiJaas principal(String principal) {
            this.principal = principal;
            return this;
        }

        GssapiJaas useTicketCache(boolean useTicketCache) {
            this.useTicketCache = useTicketCache;
            return this;
        }

        protected void doBuild(StringBuilder sb) {
            if (useTicketCache) {
                sb.append(" useTicketCache=%s".formatted(useTicketCache));
            } else {
                sb.append(" useKeyTab=%s storeKey=%s".formatted(useKeyTab, storeKey));
                if (keyTab != null) {
                    sb.append(" keyTab='%s'".formatted(keyTab));
                }
                sb.append(" principal='%s'".formatted(principal));
            }
        }
    }

    private static class AwsMskIamJaas extends JaasConfig {

        private String credentialProfileName;

        private String roleArn;

        private String roleSessionName;

        private String stsRegion;

        AwsMskIamJaas() {
            super(SaslMechanism.AWS_MSK_IAM);
        }

        public AwsMskIamJaas withCredentialProfileName(String credentialProfileName) {
            this.credentialProfileName = credentialProfileName;
            return this;
        }

        public AwsMskIamJaas withRoleArn(String roleArn) {
            this.roleArn = roleArn;
            return this;
        }

        public AwsMskIamJaas withRoleSessionName(String roleSessionName) {
            this.roleSessionName = roleSessionName;
            return this;
        }

        public AwsMskIamJaas withStsRegion(String stsRegion) {
            this.stsRegion = stsRegion;
            return this;
        }

        protected void doBuild(StringBuilder sb) {
            if (credentialProfileName != null) {
                sb.append(String.format(" awsProfileName=\"%s\"".formatted(credentialProfileName)));
            } else if (roleArn != null) {
                sb.append(String.format(" awsRoleArn=\"%s\"", roleArn));
                if (roleSessionName != null) {
                    sb.append(String.format(" awsRoleSessionName=\"%s\"", roleSessionName));
                }
                if (stsRegion != null) {
                    sb.append(String.format(" awsStsRegion=\"%s\"", stsRegion));
                }
            }
        }
    }

    private String namespaced(String key) {
        return namespace.isEmpty() ? key : namespace + "." + key;
    }

    public boolean isEnabled() {
        return parentConfig.getBoolean(enablingConfig);
    }

    private SaslMechanism authenticationMechanism() {
        return SaslMechanism.fromName(
                parentConfig.get(
                        namespaced(BrokerAuthenticationConfigs.SASL_MECHANISM),
                        ConfType.SASL_MECHANISM,
                        false));
    }

    private String authenticationUsername() {
        return parentConfig.getText(namespaced(BrokerAuthenticationConfigs.USERNAME), true);
    }

    private String authenticationPassword() {
        return parentConfig.getText(namespaced(BrokerAuthenticationConfigs.PASSWORD), true);
    }

    private boolean isGssapiEnabled() {
        return authenticationMechanism().equals(SaslMechanism.GSSAPI);
    }

    private boolean gssapiUseKeyTab() {
        return parentConfig.getBoolean(
                namespaced(BrokerAuthenticationConfigs.GSSAPI_KEY_TAB_ENABLE));
    }

    private String gssapiKeyTab() {
        return parentConfig.getFile(
                namespaced(BrokerAuthenticationConfigs.GSSAPI_KEY_TAB_PATH), gssapiUseKeyTab());
    }

    private boolean gssapiStoreKey() {
        return parentConfig.getBoolean(
                namespaced(BrokerAuthenticationConfigs.GSSAPI_STORE_KEY_ENABLE));
    }

    private String gssapiPrincipal() {
        return parentConfig.getText(
                namespaced(BrokerAuthenticationConfigs.GSSAPI_PRINCIPAL), !gssapiUseTicketCache());
    }

    private String gssapiKerberosServiceName() {
        return parentConfig.getText(
                namespaced(BrokerAuthenticationConfigs.GSSAPI_KERBEROS_SERVICE_NAME));
    }

    private boolean gssapiUseTicketCache() {
        return parentConfig.getBoolean(
                namespaced(BrokerAuthenticationConfigs.GSSAPI_TICKET_CACHE_ENABLE));
    }

    private boolean isAwsMskIamEnabled() {
        return authenticationMechanism().equals(SaslMechanism.AWS_MSK_IAM);
    }

    private String awsMskIamCredentialProfileName() {
        return parentConfig.getText(
                namespaced(BrokerAuthenticationConfigs.AWS_MSK_IAM_CREDENTIAL_PROFILE_NAME));
    }

    private String awsMskIamRoleArn() {
        return parentConfig.getText(namespaced(BrokerAuthenticationConfigs.AWS_MSK_IAM_ROLE_ARN));
    }

    private String awsMskIamRoleSessionName() {
        return parentConfig.getText(
                namespaced(BrokerAuthenticationConfigs.AWS_MSK_IAM_ROLE_SESSION_NAME));
    }

    private String awsMskIamStsRegion() {
        return parentConfig.getText(namespaced(BrokerAuthenticationConfigs.AWS_MSK_IAM_STS_REGION));
    }
}
