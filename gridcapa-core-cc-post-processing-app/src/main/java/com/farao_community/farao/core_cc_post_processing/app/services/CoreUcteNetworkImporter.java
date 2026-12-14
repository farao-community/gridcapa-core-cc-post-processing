/*
 * Copyright (c) 2023, RTE (http://www.rte-france.com)
 *  This Source Code Form is subject to the terms of the Mozilla Public
 *  License, v. 2.0. If a copy of the MPL was not distributed with this
 *  file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.farao_community.farao.core_cc_post_processing.app.services;

import com.powsybl.iidm.network.LoadType;
import com.powsybl.iidm.network.Network;
import com.powsybl.iidm.network.TieLine;
import com.powsybl.iidm.network.VoltageLevel;
import com.powsybl.openrao.virtualhubs.VirtualHub;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.InputStream;
import java.nio.file.Path;
import java.util.List;

/**
 * @author Baptiste Seguinot {@literal <baptiste.seguinot at rte-france.com}
 * @author Vincent Bochet {@literal <vincent.bochet at rte-france.com}
 */
// TODO Find a way to share this class between gridcapa-core-cc and gridcapa-core-cc-post-processing
@Service
public class CoreUcteNetworkImporter {
    private static final Logger LOGGER = LoggerFactory.getLogger(CoreUcteNetworkImporter.class);

    private final PisaService pisaService;

    public CoreUcteNetworkImporter(final PisaService pisaService) {
        this.pisaService = pisaService;
    }

    public Network loadNetwork(final String filename, final InputStream inputStream, final List<VirtualHub> virtualHubs) {
        final Network network = Network.read(filename, inputStream);
        processNetworkForCoreCC(network, virtualHubs);
        return network;
    }

    public Network loadNetwork(final Path path, final List<VirtualHub> virtualHubs) {
        final Network network = Network.read(path);
        processNetworkForCoreCC(network, virtualHubs);
        return network;
    }

    public void processNetworkForCoreCC(final Network network, final List<VirtualHub> virtualHubs) {
        /*
         UCTE-DEF file does not provide configuration for default nominal voltage setup.

         This post processor modifies default nominal voltages in order to adapt it to FMAX
         calculation based on IMAX.

         By default, UCTE sets nominal voltage to 220 and 380kV for the voltage levels 6 and 7, whereas
         default values of Core countries are 225 and 400 kV instead.
         */
        updateVoltageLevelNominalV(network);

        /*
        When importing an UCTE network file, powsybl ignores generators and loads that do not have an initial power flow.

        It can cause an error if a GLSK file associated to this network includes some factors on
        these nodes. The GLSK importers looks for a Generator (GSK) or Load (LSK) associated to this
        node. If the Generator/Load does not exist, the GLSK cannot be created.

        This post process fix this problem, by creating for all missing generators a generator (P, Q = 0),
        and all missing loads a load (P, Q = 0).
        */
        createMissingGeneratorsAndLoads(network);

        /*
        Temporary patch to make OLF work
         */
        alignDisconnectionOfTieLines(network);

        /*
        PISA HVDC is represented by fictitious generators linked to Xnodes.
        When importing such an UCTE network, Xnodes from France and Italy are merged and PowSyBl imports generator's
        data as Generation on the boundary line. But we need fictitious generators in the network to properly import
        PISA remedial actions.
        To do so, generators are first created with the "createMissingGeneratorsAndLoads" method called above, with
        arbitrary data. We then need to update the generators with values provided in the Generation object of the
        boundary line. Finally, as initial setpoints of opposed generators may not be properly aligned, we need to
        force the alignment.
        */
        pisaService.setupGenerators(network, virtualHubs);
    }

    private void updateVoltageLevelNominalV(final Network network) {
        network.getVoltageLevelStream().forEach(voltageLevel -> {
            // Nominal voltage should only be changed if it is equal to the default nominal voltage of voltage level 6 or 7
            if (safeDoubleEquals(voltageLevel.getNominalV(), 380)) {
                voltageLevel.setNominalV(400);
            } else if (safeDoubleEquals(voltageLevel.getNominalV(), 220)) {
                voltageLevel.setNominalV(225);
            }
        });
    }

    private boolean safeDoubleEquals(final double a, final double b) {
        return Math.abs(a - b) < 1e-3;
    }

    private void createMissingGeneratorsAndLoads(final Network network) {
        network.getVoltageLevelStream().forEach(
            voltageLevel -> voltageLevel.getBusBreakerView().getBuses().forEach(bus -> {
                createMissingGenerator(network, voltageLevel, bus.getId());
                createMissingLoad(network, voltageLevel, bus.getId());
            }));
    }

    private void createMissingGenerator(final Network network, final VoltageLevel voltageLevel, final String busId) {
        final String generatorId = busId + "_generator";
        if (network.getGenerator(generatorId) == null) {
            try {
                voltageLevel.newGenerator()
                    .setBus(busId)
                    .setEnsureIdUnicity(true)
                    .setId(generatorId)
                    .setMaxP(9999)
                    .setMinP(0)
                    .setTargetP(0)
                    .setLocalTargetQ(0)
                    .setLocalTargetV(voltageLevel.getNominalV())
                    .newVoltageRegulation().withRegulating(false).add()
                    .add()
                    .newMinMaxReactiveLimits().setMaxQ(99999).setMinQ(99999).add();
            } catch (final Exception e) {
                LOGGER.warn("Can't create generator {}", generatorId, e);
            }
        }
    }

    private void createMissingLoad(final Network network, final VoltageLevel voltageLevel, final String busId) {
        final String loadId = busId + "_load";
        if (network.getLoad(loadId) == null) {
            try {
                voltageLevel.newLoad()
                    .setBus(busId)
                    .setEnsureIdUnicity(true)
                    .setId(loadId)
                    .setP0(0)
                    .setQ0(0)
                    .setLoadType(LoadType.FICTITIOUS)
                    .add();
            } catch (final Exception e) {
                LOGGER.warn("Can't create load {}", loadId, e);
            }
        }
    }

    private void alignDisconnectionOfTieLines(final Network network) {
        network.getBranchStream()
            .filter(TieLine.class::isInstance)
            .forEach(tl -> {
                if (!tl.getTerminal1().isConnected() || !tl.getTerminal2().isConnected()) {
                    tl.getTerminal1().disconnect();
                    tl.getTerminal2().disconnect();
                }
            });
    }
}
