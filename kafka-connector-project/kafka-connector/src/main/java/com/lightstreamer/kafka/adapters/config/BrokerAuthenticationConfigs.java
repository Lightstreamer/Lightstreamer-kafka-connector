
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

import com.lightstreamer.kafka.adapters.config.nested.AuthenticationConfigs;
import com.lightstreamer.kafka.adapters.config.nested.AwsMskIamConfigs;
import com.lightstreamer.kafka.adapters.config.nested.GssapiConfigs;
import com.lightstreamer.kafka.adapters.config.specs.ConfigTypes.SaslMechanism;
import com.lightstreamer.kafka.adapters.config.specs.ConfigsSpec;

import java.util.Map;
import java.util.function.BiFunction;

public class BrokerAuthenticationConfigs {

    public static final String NAME_SPACE = "authentication";
    public static final String SASL_MECHANISM = ns(AuthenticationConfigs.SASL_MECHANISM);

    public static final String USERNAME = ns(AuthenticationConfigs.USERNAME);
    public static final String PASSWORD = ns(AuthenticationConfigs.PASSWORD);

    public static final String GSSAPI_KERBEROS_SERVICE_NAME =
            ns(GssapiConfigs.GSSAPI_KERBEROS_SERVICE_NAME);
    public static final String GSSAPI_KEY_TAB_ENABLE = ns(GssapiConfigs.GSSAPI_KEY_TAB_ENABLE);
    public static final String GSSAPI_KEY_TAB_PATH = ns(GssapiConfigs.GSSAPI_KEY_TAB_PATH);
    public static final String GSSAPI_STORE_KEY_ENABLE = ns(GssapiConfigs.GSSAPI_STORE_KEY_ENABLE);
    public static final String GSSAPI_PRINCIPAL = ns(GssapiConfigs.GSSAPI_PRINCIPAL);
    public static final String GSSAPI_TICKET_CACHE_ENABLE =
            ns(GssapiConfigs.GSSAPI_TICKET_CACHE_ENABLE);

    public static final String AWS_MSK_IAM_CREDENTIAL_PROFILE_NAME =
            ns(AwsMskIamConfigs.CREDENTIAL_PROFILE_NAME);

    public static final String AWS_MSK_IAM_ROLE_ARN = ns(AwsMskIamConfigs.ROLE_ARN);

    public static final String AWS_MSK_IAM_ROLE_SESSION_NAME =
            ns(AwsMskIamConfigs.ROLE_SESSION_NAME);

    public static final String AWS_MSK_IAM_STS_REGION = ns(AwsMskIamConfigs.STS_REGION);

    public static final String AWS_MSK_IAM_CALLBACK_HANDLER_CLASS =
            "software.amazon.msk.auth.iam.IAMClientCallbackHandler";

    record SaslMechanismMatcher(SaslMechanism mechanism)
            implements BiFunction<Map<String, String>, String, Boolean> {
        @Override
        public Boolean apply(Map<String, String> map, String key) {
            return mechanism.toString().equals(map.get(key));
        }
    }

    static String ns(String key) {
        return namespaced(NAME_SPACE, key);
    }

    static ConfigsSpec spec() {
        return AuthenticationConfigs.spec()
                .withEnabledChildConfigs(
                        GssapiConfigs.spec(),
                        new SaslMechanismMatcher(SaslMechanism.GSSAPI),
                        AuthenticationConfigs.SASL_MECHANISM)
                .withEnabledChildConfigs(
                        AwsMskIamConfigs.spec(),
                        new SaslMechanismMatcher(SaslMechanism.AWS_MSK_IAM),
                        AuthenticationConfigs.SASL_MECHANISM)
                .withNamespace(NAME_SPACE);
    }

    static ConfigsSpec spec(String nameSpace) {
        return spec().withNamespace(nameSpace);
    }

    private BrokerAuthenticationConfigs() {}
}
