/*
 * Copyright (c) 2023, RTE (http://www.rte-france.com)
 *  This Source Code Form is subject to the terms of the Mozilla Public
 *  License, v. 2.0. If a copy of the MPL was not distributed with this
 *  file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.farao_community.farao.core_cc_post_processing.app.configuration;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * @author Thomas Bouquet {@literal <thomas.bouquet at rte-france.com>}
 */
@SpringBootTest
@ActiveProfiles("testConfiguration")
class CoreCCPostProcessingConfigurationTest {
    @Autowired
    CoreCCPostProcessingConfiguration coreCCPostProcessingConfiguration;

    @Test
    void autowiredCoreCCPostProcessingConfiguration() {
        Assertions.assertThat(coreCCPostProcessingConfiguration).isNotNull();
        Assertions.assertThat(coreCCPostProcessingConfiguration.getUrl()).isNotNull();
        Assertions.assertThat(coreCCPostProcessingConfiguration.getUrl().taskManagerBusinessDateUrl())
            .isEqualTo("http://localhost:8080/tasks/businessdate/");
        Assertions.assertThat(coreCCPostProcessingConfiguration.getUrl().taskManagerTimestampUrl())
            .isEqualTo("http://localhost:8080/tasks/");
        Assertions.assertThat(coreCCPostProcessingConfiguration.getProcess()).isNotNull();
        Assertions.assertThat(coreCCPostProcessingConfiguration.getProcess().tag())
            .isEqualTo("CORE_CC");
        Assertions.assertThat(coreCCPostProcessingConfiguration.getProcess().timezone())
            .isEqualTo("CET");
    }

    @Test
    void customCoreCCPostProcessingConfiguration() {
        CoreCCPostProcessingConfiguration.ProcessProperties processProperties = new CoreCCPostProcessingConfiguration.ProcessProperties("test", "Europe/Brussels");
        CoreCCPostProcessingConfiguration.UrlProperties urlProperties = new CoreCCPostProcessingConfiguration.UrlProperties("task_manager_2023-08-04T14:30:00Z", "task_manager_20230804");
        CoreCCPostProcessingConfiguration customCoreCCPostProcessingConfiguration = new CoreCCPostProcessingConfiguration(urlProperties, processProperties);
        assertEquals("task_manager_2023-08-04T14:30:00Z", customCoreCCPostProcessingConfiguration.getUrl().taskManagerTimestampUrl());
        assertEquals("task_manager_20230804", customCoreCCPostProcessingConfiguration.getUrl().taskManagerBusinessDateUrl());
        assertEquals("test", customCoreCCPostProcessingConfiguration.getProcess().tag());
        assertEquals("Europe/Brussels", customCoreCCPostProcessingConfiguration.getProcess().timezone());
    }
}
