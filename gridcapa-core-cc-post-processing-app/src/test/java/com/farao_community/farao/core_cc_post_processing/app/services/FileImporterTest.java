/*
 * Copyright (c) 2026, RTE (http://www.rte-france.com)
 *  This Source Code Form is subject to the terms of the Mozilla Public
 *  License, v. 2.0. If a copy of the MPL was not distributed with this
 *  file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.farao_community.farao.core_cc_post_processing.app.services;

import com.farao_community.farao.gridcapa.task_manager.api.ProcessFileDto;
import com.farao_community.farao.gridcapa.task_manager.api.ProcessFileStatus;
import com.farao_community.farao.gridcapa_core_cc.common.services.CoreUcteNetworkImporter;
import com.farao_community.farao.minio_adapter.starter.MinioAdapter;
import com.powsybl.iidm.network.BoundaryLine;
import com.powsybl.iidm.network.Network;
import com.powsybl.iidm.network.Terminal;
import com.powsybl.iidm.network.VoltageLevel;
import com.powsybl.openrao.data.crac.api.Crac;
import com.powsybl.openrao.data.crac.api.parameters.CracCreationParameters;
import com.powsybl.openrao.data.crac.api.parameters.JsonCracCreationParameters;
import com.powsybl.openrao.data.crac.io.fbconstraint.FbConstraintImporter;
import com.powsybl.openrao.data.crac.io.fbconstraint.parameters.FbConstraintCracCreationParameters;
import com.powsybl.openrao.virtualhubs.HvdcConverter;
import com.powsybl.openrao.virtualhubs.HvdcLine;
import com.powsybl.openrao.virtualhubs.HvdcPole;
import com.powsybl.openrao.virtualhubs.InternalHvdc;
import com.powsybl.openrao.virtualhubs.MarketArea;
import com.powsybl.openrao.virtualhubs.VirtualHub;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.InputStream;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * @author Vincent Bochet {@literal <vincent.bochet at rte-france.com>}
 */
@ExtendWith(MockitoExtension.class)
class FileImporterTest {
    private static final String POLE_ID = "ID_OF_POLE";
    private static final String POLE_EIC = "EIC_OF_POLE";
    private static final String HVDC_EIC = "EIC_OF_HVDC";
    private static final String HVDC_CODE = "CODE_OF_HVDC";

    @InjectMocks
    private FileImporter fileImporter;
    @Mock
    private CoreUcteNetworkImporter coreUcteNetworkImporter;
    @Mock
    private MinioAdapter minioAdapter;

    private final ProcessFileDto networkProcessFile = new ProcessFileDto("network.uct", "", ProcessFileStatus.VALIDATED, "network.uct", "docId", OffsetDateTime.now());
    private final ProcessFileDto cracProcessFile = new ProcessFileDto("crac.xml", "", ProcessFileStatus.VALIDATED, "crac.xml", "docId", OffsetDateTime.now());
    private final ProcessFileDto refprogProcessFile = new ProcessFileDto("refprog.xml", "", ProcessFileStatus.VALIDATED, "refprog.xml", "docId", OffsetDateTime.now());
    private final ProcessFileDto virtualhubsProcessFile = new ProcessFileDto("virtualhubs.xml", "", ProcessFileStatus.VALIDATED, "virtualhubs.xml", "docId", OffsetDateTime.now());
    private final ProcessFileDto raoResultProcessFile = new ProcessFileDto("raoResult.json", "", ProcessFileStatus.VALIDATED, "raoResult.json", "docId", OffsetDateTime.now());
    private final ProcessFileDto metadataProcessFile = new ProcessFileDto("metadata.json", "", ProcessFileStatus.VALIDATED, "metadata.json", "docId", OffsetDateTime.now());

    private InputStream networkInputStream;
    private InputStream cracInputStream;
    private InputStream refprogInputStream;
    private InputStream virtualhubsInputStream;
    private InputStream raoResultInputStream;
    private InputStream metadataInputStream;

    private final OffsetDateTime timestamp = OffsetDateTime.parse("2023-08-21T15:30Z");
    private Network network;
    private CracCreationParameters cracCreationParameters;
    private Crac crac;

    @BeforeEach
    void setUp() {
        networkInputStream = Objects.requireNonNull(getClass().getResourceAsStream("/services/network.uct"));
        cracInputStream = Objects.requireNonNull(getClass().getResourceAsStream("/services/crac.xml"));
        refprogInputStream = Objects.requireNonNull(getClass().getResourceAsStream("/services/refprog.xml"));
        virtualhubsInputStream = Objects.requireNonNull(getClass().getResourceAsStream("/services/virtualhubs.xml"));
        raoResultInputStream = Objects.requireNonNull(getClass().getResourceAsStream("/services/raoResult.json"));
        metadataInputStream = Objects.requireNonNull(getClass().getResourceAsStream("/services/metadata.json"));

        network = Network.read("network.uct", Objects.requireNonNull(getClass().getResourceAsStream("/services/network.uct")));
        cracCreationParameters = JsonCracCreationParameters.read(getClass().getResourceAsStream("/crac/cracCreationParameters.json"));
        cracCreationParameters.addExtension(FbConstraintCracCreationParameters.class, getFbConstraintCracCreationParameters());
        crac = new FbConstraintImporter().importData(
            Objects.requireNonNull(getClass().getResourceAsStream("/services/crac.xml")), cracCreationParameters, network
        ).getCrac();
    }

    private FbConstraintCracCreationParameters getFbConstraintCracCreationParameters() {
        final FbConstraintCracCreationParameters fbConstraintCracCreationParameters = new FbConstraintCracCreationParameters();
        fbConstraintCracCreationParameters.setTimestamp(timestamp);
        return fbConstraintCracCreationParameters;
    }

    @Test
    void importNetworkTest() {
        Mockito.when(minioAdapter.getFileFromFullPath("network.uct")).thenReturn(networkInputStream);
        Mockito.when(coreUcteNetworkImporter.loadNetwork(Mockito.any(), Mockito.eq(networkInputStream), Mockito.anyList()))
            .thenReturn(network);
        Assertions.assertThat(fileImporter.importNetwork(networkProcessFile, List.of())).isNotNull();
    }

    private static HvdcPole getHvdcPole(final String suffix) {
        return new HvdcPole(
            POLE_ID + suffix,
            POLE_EIC + suffix,
            List.of(
                new HvdcConverter("node " + suffix + "A", "station A"),
                new HvdcConverter("node " + suffix + "B", "station B")
            ),
            List.of(new HvdcLine(suffix, "node " + suffix + "A", "node " + suffix + "B"))
        );
    }

    private static BoundaryLine getBoundaryLine(final String stationId, final String nodeName) {
        final VoltageLevel voltageLevel = Mockito.mock(VoltageLevel.class);
        Mockito.when(voltageLevel.getId()).thenReturn(stationId);

        final Terminal terminal = Mockito.mock(Terminal.class);
        Mockito.when(terminal.getVoltageLevel()).thenReturn(voltageLevel);

        final BoundaryLine boundaryLine = Mockito.mock(BoundaryLine.class);
        Mockito.when(boundaryLine.getPairingKey()).thenReturn(nodeName);
        Mockito.when(boundaryLine.getTerminal()).thenReturn(terminal);

        return boundaryLine;
    }

    @Test
    void getFbConstraintCracCreationParametersTest() {
        final InternalHvdc internalHvdc = new InternalHvdc(
            HVDC_EIC,
            HVDC_CODE,
            List.of(getHvdcPole("1"), getHvdcPole("2")),
            new MarketArea("AreaCode", "AreaEic", true, false, true, false, null, null, false, true),
            false,
            false
        );

        final VirtualHub virtualHub1 = Mockito.mock(VirtualHub.class);
        Mockito.when(virtualHub1.code()).thenReturn("code1");
        Mockito.when(virtualHub1.oppositeHub()).thenReturn("code2");
        Mockito.when(virtualHub1.nodeName()).thenReturn("node1");

        final VirtualHub virtualHub2 = Mockito.mock(VirtualHub.class);
        Mockito.when(virtualHub2.code()).thenReturn("code2");
        Mockito.when(virtualHub2.nodeName()).thenReturn("node2");

        final BoundaryLine boundaryLine1 = getBoundaryLine("station1", "node1");
        final BoundaryLine boundaryLine2 = getBoundaryLine("station2", "node2");

        final Network network = Mockito.mock(Network.class);
        Mockito.when(network.getBoundaryLineStream()).thenAnswer(x -> Stream.of(boundaryLine1, boundaryLine2));

        final FbConstraintCracCreationParameters parameters = fileImporter.getFbConstraintCracCreationParameters(
            timestamp, List.of(internalHvdc), List.of(virtualHub1, virtualHub2), List.of("code1", "code2"), network
        );

        Assertions.assertThat(parameters).isNotNull();
        Assertions.assertThat(parameters.getTimestamp()).isEqualTo(timestamp);
        Assertions.assertThat(parameters.getIcsCostUp()).isEqualTo(10.0);
        Assertions.assertThat(parameters.getIcsCostDown()).isEqualTo(10.0);

        Assertions.assertThat(parameters.getHvdcConverters())
            .containsExactlyInAnyOrderEntriesOf(Map.of(
                "node 1A", "station A",
                "node 1B", "station B",
                "node 2A", "station A",
                "node 2B", "station B",
                "node1", "station1",
                "node2", "station2"
            ));

        Assertions.assertThat(parameters.getHvdcLines())
            .containsExactlyInAnyOrder(
                new com.powsybl.openrao.data.crac.io.fbconstraint.parameters.HvdcLine("node 1A", "node 1B"),
                new com.powsybl.openrao.data.crac.io.fbconstraint.parameters.HvdcLine("node 2A", "node 2B"),
                new com.powsybl.openrao.data.crac.io.fbconstraint.parameters.HvdcLine("node1", "node2")
            );
    }

    @Test
    void importCracCreationContextTest() {
        Mockito.when(minioAdapter.getFileFromFullPath("crac.xml")).thenReturn(cracInputStream);
        Assertions.assertThat(fileImporter.importCracCreationContext(cracProcessFile, cracCreationParameters, network)).isNotNull();
    }

    @Test
    void importCracTest() {
        Mockito.when(minioAdapter.getFileFromFullPath("crac.xml")).thenReturn(cracInputStream);
        Assertions.assertThat(fileImporter.importCrac(cracProcessFile, cracCreationParameters, network)).isNotNull();
    }

    @Test
    void importNativeCracTest() {
        Mockito.when(minioAdapter.getFileFromFullPath("crac.xml")).thenReturn(cracInputStream);
        Assertions.assertThat(fileImporter.importNativeCrac(cracProcessFile)).isNotNull();
    }

    @Test
    void importNativeRefProgTest() {
        Mockito.when(minioAdapter.getFileFromFullPath("refprog.xml")).thenReturn(refprogInputStream);
        Assertions.assertThat(fileImporter.importNativeRefProg(refprogProcessFile)).isNotNull();
    }

    @Test
    void importVirtualHubsConfigurationTest() {
        Mockito.when(minioAdapter.getFileFromFullPath("virtualhubs.xml")).thenReturn(virtualhubsInputStream);
        Assertions.assertThat(fileImporter.importVirtualHubsConfiguration(virtualhubsProcessFile)).isNotNull();
    }

    @Test
    void importRaoResultTest() {
        Mockito.when(minioAdapter.getFileFromFullPath("raoResult.json")).thenReturn(raoResultInputStream);
        Assertions.assertThat(fileImporter.importRaoResult(raoResultProcessFile, crac)).isNotNull();
    }

    @Test
    void importTaskMetadataTest() {
        Mockito.when(minioAdapter.getFileFromFullPath("metadata.json")).thenReturn(metadataInputStream);
        Assertions.assertThat(fileImporter.importTaskMetadata(metadataProcessFile)).isNotNull();
    }
}
