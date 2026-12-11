/*
 * Copyright (c) 2026, RTE (http://www.rte-france.com)
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.farao_community.farao.core_cc_post_processing.app.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @author Vincent Bochet {@literal <vincent.bochet at rte-france.com>}
 */
@Configuration
@ConfigurationProperties("core-cc-post-processing.pisa-hvdc")
public class PisaHvdcConfiguration {
    private final Map<String, String> refprogTimeseriesToGenerators = new HashMap<>();
    private final List<String> virtualHubCodes = new ArrayList<>();

    public Map<String, String> getRefprogTimeseriesToGenerators() {
        return refprogTimeseriesToGenerators;
    }

    public List<String> getVirtualHubCodes() {
        return virtualHubCodes;
    }

    public record RefprogTimeseriesToGenerator(String timeseriesId, String generatorId) {

    }
}
