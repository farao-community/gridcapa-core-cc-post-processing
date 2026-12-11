/*
 * Copyright (c) 2023, RTE (http://www.rte-france.com)
 *  This Source Code Form is subject to the terms of the Mozilla Public
 *  License, v. 2.0. If a copy of the MPL was not distributed with this
 *  file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.farao_community.farao.core_cc_post_processing.app.services;

import com.farao_community.farao.core_cc_post_processing.app.Utils;
import com.farao_community.farao.core_cc_post_processing.app.entities.HourlyFbConstraintInfo;
import com.farao_community.farao.gridcapa.task_manager.api.ProcessFileDto;
import com.farao_community.farao.gridcapa.task_manager.api.ProcessFileStatus;
import com.farao_community.farao.gridcapa.task_manager.api.TaskDto;
import com.powsybl.iidm.network.Network;
import com.powsybl.openrao.data.crac.api.Crac;
import com.powsybl.openrao.data.crac.api.CracCreationContext;
import com.powsybl.openrao.data.crac.api.parameters.CracCreationParameters;
import com.powsybl.openrao.data.crac.api.parameters.JsonCracCreationParameters;
import com.powsybl.openrao.data.crac.io.fbconstraint.FbConstraintImporter;
import com.powsybl.openrao.data.crac.io.fbconstraint.parameters.FbConstraintCracCreationParameters;
import com.powsybl.openrao.data.crac.io.fbconstraint.xsd.FlowBasedConstraintDocument;
import com.powsybl.openrao.data.crac.io.fbconstraint.xsd.IndependantComplexVariant;
import com.powsybl.openrao.data.raoresult.api.RaoResult;
import jakarta.xml.bind.JAXBContext;
import jakarta.xml.bind.JAXBException;
import jakarta.xml.bind.Unmarshaller;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.threeten.extra.Interval;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

/**
 * @author Thomas Bouquet {@literal <thomas.bouquet at rte-france.com>}
 */
class HourlyFbConstraintInfoGeneratorTest {

    private final OffsetDateTime timestamp = OffsetDateTime.parse("2023-08-21T15:30Z");
    private final Instant instantStart = Instant.parse("2023-08-21T15:16:00Z");
    private final Instant instantEnd = Instant.parse("2023-08-21T15:17:00Z");
    private final Interval interval = Interval.of(instantStart, instantEnd);
    private final FileImporter fileImporter = mock(FileImporter.class);
    private Network network;
    private CracCreationContext cracCreationContext;
    private Crac crac;
    private FlowBasedConstraintDocument nativeCrac;
    private RaoResult raoResult;

    @BeforeEach
    void setUp() throws IOException, JAXBException {
        importNetwork();
        importCracCreationContext();
        importCrac();
        importNativeCrac();
        importRaoResult();
    }

    private void importNetwork() {
        final InputStream networkInputStream = Objects.requireNonNull(getClass().getResourceAsStream("/services/network.uct"));
        network = Network.read("network.uct", networkInputStream);
    }

    private FbConstraintCracCreationParameters getFbConstraintCracCreationParameters() {
        final FbConstraintCracCreationParameters fbConstraintCracCreationParameters = new FbConstraintCracCreationParameters();
        fbConstraintCracCreationParameters.setTimestamp(timestamp);
        return fbConstraintCracCreationParameters;
    }

    private void importCracCreationContext() {
        final CracCreationParameters cracCreationParameters = JsonCracCreationParameters.read(getClass().getResourceAsStream("/crac/cracCreationParameters.json"));
        cracCreationParameters.addExtension(FbConstraintCracCreationParameters.class, getFbConstraintCracCreationParameters());

        final InputStream cracInputStream = Objects.requireNonNull(getClass().getResourceAsStream("/services/crac.xml"));
        cracCreationContext = new FbConstraintImporter().importData(cracInputStream, cracCreationParameters, network);
    }

    private void importCrac() {
        importCracCreationContext();
        crac = cracCreationContext.getCrac();
    }

    private void importNativeCrac() throws JAXBException {
        final Unmarshaller fbConstraintDocumentUnmarshaller = JAXBContext.newInstance(FlowBasedConstraintDocument.class).createUnmarshaller();
        final InputStream cracInputStream = Objects.requireNonNull(getClass().getResourceAsStream("/services/crac.xml"));
        nativeCrac = (FlowBasedConstraintDocument) fbConstraintDocumentUnmarshaller.unmarshal(cracInputStream);
    }

    private void importRaoResult() throws IOException {
        final InputStream raoResultInputStream = Objects.requireNonNull(getClass().getResourceAsStream("/services/raoResult.json"));
        raoResult = RaoResult.read(raoResultInputStream, crac);
    }

    @Test
    void generate() {
        final ProcessFileDto networkProcessFile = new ProcessFileDto("network.uct", "", ProcessFileStatus.VALIDATED, "network.uct", "docId", OffsetDateTime.now());
        final ProcessFileDto cracProcessFile = new ProcessFileDto("crac.xml", "", ProcessFileStatus.VALIDATED, "crac.xml", "docId", OffsetDateTime.now());
        final ProcessFileDto raoResultProcessFile = new ProcessFileDto("raoResult.json", "", ProcessFileStatus.VALIDATED, "raoResult.json", "docId", OffsetDateTime.now());

        final TaskDto taskDto = Utils.SUCCESS_TASK_2023;
        doReturn(network).when(fileImporter).importNetwork(networkProcessFile, List.of());
        doReturn(getFbConstraintCracCreationParameters()).when(fileImporter).getFbConstraintCracCreationParameters(any(), any(), any(), any(), eq(network));
        doReturn(crac).when(fileImporter).importCrac(eq(cracProcessFile), any(), eq(network));
        doReturn(cracCreationContext).when(fileImporter).importCracCreationContext(eq(cracProcessFile), any(), eq(network));
        doReturn(nativeCrac).when(fileImporter).importNativeCrac(cracProcessFile);
        doReturn(raoResult).when(fileImporter).importRaoResult(raoResultProcessFile, crac);
        //crac creation parameters
        final CracCreationParameters cracCreationParameters = JsonCracCreationParameters.read(getClass().getResourceAsStream("/crac/cracCreationParameters.json"));
        HourlyFbConstraintInfoGenerator hourlyFbConstraintInfoGenerator = new HourlyFbConstraintInfoGenerator(
            nativeCrac, interval, taskDto, fileImporter, cracCreationParameters, List.of(), List.of(), List.of()
        );
        HourlyFbConstraintInfo hourlyFbConstraintInfo = hourlyFbConstraintInfoGenerator.generate(raoResultProcessFile, networkProcessFile, cracProcessFile);
        checkCriticalBranchesWithTatlPatl(hourlyFbConstraintInfo);
        checkComplexVariants(hourlyFbConstraintInfo);
    }

    private static void checkComplexVariants(HourlyFbConstraintInfo hourlyFbConstraintInfo) {
        assertEquals(1, hourlyFbConstraintInfo.getComplexVariants().size());
        final IndependantComplexVariant independantComplexVariant = hourlyFbConstraintInfo.getComplexVariants().getFirst();
        assertEquals("CRA_150001", independantComplexVariant.getId());
        assertEquals(2, independantComplexVariant.getActionsSet().size());
        assertEquals("open_fr1_fr3", independantComplexVariant.getActionsSet().get(0).getName());
        assertEquals("pst_be", independantComplexVariant.getActionsSet().get(1).getName());
    }

    private static void checkCriticalBranchesWithTatlPatl(HourlyFbConstraintInfo hourlyFbConstraintInfo) {
        assertEquals(11, hourlyFbConstraintInfo.getCriticalBranches().size());
        assertEquals("de2_nl3_N", hourlyFbConstraintInfo.getCriticalBranches().get(0).getId());
        assertEquals("fr4_de1_N", hourlyFbConstraintInfo.getCriticalBranches().get(1).getId());
        assertEquals("nl2_be3_N", hourlyFbConstraintInfo.getCriticalBranches().get(2).getId());
        assertEquals("fr3_fr5_CO1 - DIR_TATL", hourlyFbConstraintInfo.getCriticalBranches().get(3).getId());
        assertEquals("fr3_fr5_CO1 - DIR_PATL", hourlyFbConstraintInfo.getCriticalBranches().get(4).getId());
        assertEquals("fr1_fr4_CO1_TATL", hourlyFbConstraintInfo.getCriticalBranches().get(5).getId());
        assertEquals("fr1_fr4_CO1_PATL", hourlyFbConstraintInfo.getCriticalBranches().get(6).getId());
        assertEquals("fr4_de1_CO1_TATL", hourlyFbConstraintInfo.getCriticalBranches().get(7).getId());
        assertEquals("fr4_de1_CO1_PATL", hourlyFbConstraintInfo.getCriticalBranches().get(8).getId());
        assertEquals("fr3_fr5_CO1 - OPP_TATL", hourlyFbConstraintInfo.getCriticalBranches().get(9).getId());
        assertEquals("fr3_fr5_CO1 - OPP_PATL", hourlyFbConstraintInfo.getCriticalBranches().get(10).getId());
    }

    @Test
    void generateForNullTask() {
        HourlyFbConstraintInfoGenerator hourlyFbConstraintInfoGenerator = new HourlyFbConstraintInfoGenerator(
            nativeCrac, interval, null, fileImporter, new CracCreationParameters(), List.of(), List.of(), List.of()
        );
        HourlyFbConstraintInfo hourlyFbConstraintInfo = hourlyFbConstraintInfoGenerator.generate(null, null, null);
        checkCriticalBranches(hourlyFbConstraintInfo);
    }

    @Test
    void generateForNotSuccessfulTask() {
        final TaskDto taskDto = Utils.ERROR_TASK_2023;
        final ProcessFileDto cracProcessFile = new ProcessFileDto("crac.xml", "", ProcessFileStatus.VALIDATED, "crac.xml", "docId", OffsetDateTime.now());

        HourlyFbConstraintInfoGenerator hourlyFbConstraintInfoGenerator = new HourlyFbConstraintInfoGenerator(
            nativeCrac, interval, taskDto, fileImporter, new CracCreationParameters(), List.of(), List.of(), List.of()
        );
        HourlyFbConstraintInfo hourlyFbConstraintInfo = hourlyFbConstraintInfoGenerator.generate(null, null, cracProcessFile);
        checkCriticalBranches(hourlyFbConstraintInfo);
    }

    private static void checkCriticalBranches(HourlyFbConstraintInfo hourlyFbConstraintInfo) {
        assertEquals(7, hourlyFbConstraintInfo.getCriticalBranches().size());
        assertEquals("fr4_de1_N", hourlyFbConstraintInfo.getCriticalBranches().get(0).getId());
        assertEquals("nl2_be3_N", hourlyFbConstraintInfo.getCriticalBranches().get(1).getId());
        assertEquals("de2_nl3_N", hourlyFbConstraintInfo.getCriticalBranches().get(2).getId());
        assertEquals("fr4_de1_CO1", hourlyFbConstraintInfo.getCriticalBranches().get(3).getId());
        assertEquals("fr3_fr5_CO1 - DIR", hourlyFbConstraintInfo.getCriticalBranches().get(4).getId());
        assertEquals("fr3_fr5_CO1 - OPP", hourlyFbConstraintInfo.getCriticalBranches().get(5).getId());
        assertEquals("fr1_fr4_CO1", hourlyFbConstraintInfo.getCriticalBranches().get(6).getId());
    }
}
