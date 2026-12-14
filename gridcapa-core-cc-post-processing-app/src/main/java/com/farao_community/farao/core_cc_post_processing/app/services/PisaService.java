/*
 * Copyright (c) 2026, RTE (http://www.rte-france.com)
 *  This Source Code Form is subject to the terms of the Mozilla Public
 *  License, v. 2.0. If a copy of the MPL was not distributed with this
 *  file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.farao_community.farao.core_cc_post_processing.app.services;

import com.farao_community.farao.core_cc_post_processing.app.configuration.PisaHvdcConfiguration;
import com.powsybl.iidm.network.BoundaryLine;
import com.powsybl.iidm.network.Generator;
import com.powsybl.iidm.network.Network;
import com.powsybl.iidm.network.Terminal;
import com.powsybl.iidm.network.VoltageLevel;
import com.powsybl.iidm.network.extensions.ActivePowerControl;
import com.powsybl.iidm.network.impl.extensions.ActivePowerControlImpl;
import com.powsybl.iidm.network.regulation.RegulationMode;
import com.powsybl.openrao.virtualhubs.VirtualHub;
import org.apache.commons.lang3.function.TriConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.powsybl.openrao.commons.logs.OpenRaoLoggerProvider.BUSINESS_WARNS;

/**
 * @author Joris Mancini {@literal <joris.mancini at rte-france.com>}
 * @author Vincent Bochet {@literal <vincent.bochet at rte-france.com}
 */
// TODO Find a way to share this class between gridcapa-core-cc and gridcapa-core-cc-post-processing
@Service
public class PisaService {
    private static final Logger LOGGER = LoggerFactory.getLogger(PisaService.class);

    private final PisaHvdcConfiguration pisaHvdcConfiguration;

    public PisaService(final PisaHvdcConfiguration pisaHvdcConfiguration) {
        this.pisaHvdcConfiguration = pisaHvdcConfiguration;
    }

    private void getPisaVirtualHubsAndApply(final TriConsumer<Network, VirtualHub, VirtualHub> consumer,
                                            final Network network,
                                            final List<VirtualHub> virtualHubs) {
        final List<VirtualHub> pisaVirtualHubs = virtualHubs.stream()
            .filter(vh -> pisaHvdcConfiguration.getVirtualHubCodes().contains(vh.code()))
            .collect(Collectors.toList()); // We need modifiable list here

        for (int i = 0; i < pisaVirtualHubs.size(); i++) {
            final VirtualHub virtualHub = pisaVirtualHubs.get(i);
            final String virtualHubCode = virtualHub.code();
            final String oppositeHubCode = virtualHub.oppositeHub();
            if (oppositeHubCode == null) {
                BUSINESS_WARNS.warn("VirtualHub {} has no opposite hub, it will be ignored", virtualHubCode);
            } else {
                final Optional<VirtualHub> oppositeVirtualHubOpt = pisaVirtualHubs.stream()
                    .filter(vh -> oppositeHubCode.equals(vh.code()))
                    .findFirst();
                if (oppositeVirtualHubOpt.isEmpty()) {
                    BUSINESS_WARNS.warn("Opposite hub {} couldn't be found, VirtualHub {} will be ignored", oppositeHubCode, virtualHubCode);
                } else {
                    // For now we work with monopolar HVDC. TODO Bipolar mode will be implemented in the future.
                    final VirtualHub oppositeVirtualHub = oppositeVirtualHubOpt.get();

                    consumer.accept(network, virtualHub, oppositeVirtualHub);

                    pisaVirtualHubs.remove(oppositeVirtualHub);
                }
            }
        }
    }

    // New method that does not exist in gridcapa-core-cc-runner's version of the class
    public Map<String, String> getPisaGeneratorNamesAndCountries(final Network network, final List<VirtualHub> virtualHubs) {
        final Map<String, String> pisaGeneratorNamesAndCountries = new HashMap<>();
        getPisaVirtualHubsAndApply(
            (n, vh1, vh2) -> {
                final BoundaryLine bl1 = getBoundaryLineFromXnode(network, vh1.nodeName());
                final BoundaryLine bl2 = getBoundaryLineFromXnode(network, vh2.nodeName());

                pisaGeneratorNamesAndCountries.put(getGeneratorIdFromBoundaryLine(bl1), vh1.relatedMa().code());
                pisaGeneratorNamesAndCountries.put(getGeneratorIdFromBoundaryLine(bl2), vh2.relatedMa().code());
            },
            network,
            virtualHubs
        );

        return pisaGeneratorNamesAndCountries;
    }

    public void setupGenerators(final Network network, final List<VirtualHub> virtualHubs) {
        getPisaVirtualHubsAndApply(this::setupGenerators, network, virtualHubs);
    }

    private void setupGenerators(final Network network, final VirtualHub fromVirtualHub, final VirtualHub toVirtualHub) {
        final BoundaryLine fromBoundaryLine = getBoundaryLineFromXnode(network, fromVirtualHub.nodeName());
        final BoundaryLine toBoundaryLine = getBoundaryLineFromXnode(network, toVirtualHub.nodeName());

        final String fromGeneratorId = getGeneratorIdFromBoundaryLine(fromBoundaryLine);
        final String toGeneratorId = getGeneratorIdFromBoundaryLine(toBoundaryLine);

        updateGeneratorWithGeneration(fromGeneratorId, fromBoundaryLine);
        updateGeneratorWithGeneration(toGeneratorId, toBoundaryLine);

        alignGenerators(network, fromGeneratorId, toGeneratorId);
    }

    private BoundaryLine getBoundaryLineFromXnode(final Network network, final String nodeName) {
        return network.getBoundaryLineStream()
            .filter(bl -> bl.getPairingKey().equals(nodeName))
            .findFirst().orElseThrow();
    }

    private void updateGeneratorWithGeneration(final String generatorId, final BoundaryLine boundaryLine) {
        final BoundaryLine.Generation generation = boundaryLine.getGeneration();
        if (generation != null) {
            final Terminal terminal = boundaryLine.getTerminal();
            final VoltageLevel voltageLevel = terminal.getVoltageLevel();
            voltageLevel.getGeneratorStream()
                .filter(g -> g.getId().equals(generatorId))
                .findAny()
                .ifPresentOrElse(
                    generator -> updateGeneratorWithGeneration(generator, generation, terminal),
                    () -> LOGGER.warn("Boundary line {} doesn't have any generator matching id {}", boundaryLine.getId(), generatorId)
                );
        }
    }

    private void updateGeneratorWithGeneration(final Generator generator,
                                               final BoundaryLine.Generation generation,
                                               final Terminal terminal) {
        generator.setMaxP(Math.min(generation.getMaxP(), 99999));
        generator.setMinP(Math.max(generation.getMinP(), -99999));
        generator.setTargetP(generation.getTargetP());
        generator.setLocalTargetQ(generation.getTargetQ());
        generator.setLocalTargetV(generation.getTargetV());
        if (generation.isVoltageRegulationOn()) {
            generator.newVoltageRegulation()
                .withRegulating(generation.isVoltageRegulationOn())
                .withMode(RegulationMode.VOLTAGE)
                .withTerminal(terminal)
                .withTargetValue(generation.getTargetV())
                .build();
        }
        generator.newMinMaxReactiveLimits()
            .setMaxQ(generation.getReactiveLimits().getMaxQ(Math.min(generation.getTargetP(), 99999)))
            .setMinQ(generation.getReactiveLimits().getMinQ(Math.max(generation.getTargetP(), -99999)))
            .add();
    }

    private String getGeneratorIdFromBoundaryLine(final BoundaryLine boundaryLine) {
        return boundaryLine
            .getTerminal()
            .getBusBreakerView()
            .getBus()
            .getId() + "_generator";
    }

    private void alignGenerators(final Network network, final String generatorId1, final String generatorId2) {
        final Generator generator1 = network.getGenerator(generatorId1);
        final Generator generator2 = network.getGenerator(generatorId2);

        generator1.addExtension(ActivePowerControl.class, new ActivePowerControlImpl<>(generator1, false, Double.NaN, Double.NaN));
        generator2.addExtension(ActivePowerControl.class, new ActivePowerControlImpl<>(generator2, false, Double.NaN, Double.NaN));
        if (Math.abs(generator1.getTargetP()) > Math.abs(generator2.getTargetP())) {
            generator2.setTargetP(-generator1.getTargetP());
        } else {
            generator1.setTargetP(-generator2.getTargetP());
        }
    }

    // TODO Remove the methods below if not used for post-processing
    public void removeGeneratorsFromNetwork(final Network network, final List<VirtualHub> virtualHubs) {
        getPisaVirtualHubsAndApply(this::removeGeneratorsFromNetwork, network, virtualHubs);
    }

    private void removeGeneratorsFromNetwork(final Network network, final VirtualHub virtualHub, final VirtualHub oppositeVirtualHub) {
        final BoundaryLine fromBoundaryLine = getBoundaryLineFromXnode(network, virtualHub.nodeName());
        final BoundaryLine toBoundaryLine = getBoundaryLineFromXnode(network, oppositeVirtualHub.nodeName());

        final String fromGeneratorId = getGeneratorIdFromBoundaryLine(fromBoundaryLine);
        final String toGeneratorId = getGeneratorIdFromBoundaryLine(toBoundaryLine);

        network.getGenerator(fromGeneratorId).remove();
        network.getGenerator(toGeneratorId).remove();
    }
}
