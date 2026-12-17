/*
 * Copyright (c) 2026, RTE (http://www.rte-france.com)
 *  This Source Code Form is subject to the terms of the Mozilla Public
 *  License, v. 2.0. If a copy of the MPL was not distributed with this
 *  file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.farao_community.farao.core_cc_post_processing.app.services;

import com.farao_community.farao.core_cc_post_processing.app.exception.CoreCCPostProcessingInternalException;
import com.farao_community.farao.gridcapa.task_manager.api.ProcessFileDto;
import com.farao_community.farao.gridcapa.task_manager.api.ProcessFileStatus;
import com.farao_community.farao.gridcapa.task_manager.api.TaskDto;
import com.farao_community.farao.gridcapa.task_manager.api.TaskStatus;
import com.farao_community.farao.minio_adapter.starter.MinioAdapter;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * @author Vincent Bochet {@literal <vincent.bochet at rte-france.com>}
 */
@SpringBootTest
@ActiveProfiles("refprog-export")
class RefProgGeneratorTest {
    @Autowired
    private RefProgGenerator refProgGenerator;
    @MockitoBean
    private MinioAdapter minioAdapter;

    private ProcessFileDto networkProcessFile;
    private ProcessFileDto raoResultProcessFile;
    private TaskDto taskDto1;
    private TaskDto taskDto2;

    @BeforeEach
    public void setup() {
        networkProcessFile = new ProcessFileDto(
            "/services/refprog-export/network.uct", "", ProcessFileStatus.VALIDATED, "network.uct", "docId", OffsetDateTime.now()
        );
        raoResultProcessFile = new ProcessFileDto(
            "/services/refprog-export/raoresult.json", "", ProcessFileStatus.VALIDATED, "raoresult.json", "docId", OffsetDateTime.now()
        );
        final ProcessFileDto cracProcessFile = new ProcessFileDto(
            "/services/refprog-export/cbcora.xml", "CBCORA", ProcessFileStatus.VALIDATED, "cbcora.xml", "docId", OffsetDateTime.now()
        );
        final ProcessFileDto refprogProcessFile = new ProcessFileDto(
            "/services/refprog-export/refprog.xml", "REFPROG", ProcessFileStatus.VALIDATED, "refprog.xml", "docId", OffsetDateTime.now()
        );
        final ProcessFileDto virtualhubProcessFile = new ProcessFileDto(
            "/services/refprog-export/virtualhubs.xml", "VIRTUALHUB", ProcessFileStatus.VALIDATED, "virtualhubs.xml", "docId", OffsetDateTime.now()
        );
        Mockito.when(minioAdapter.getFileFromFullPath(Mockito.any()))
            .thenAnswer(x -> getClass().getResourceAsStream(x.getArgument(0)));

        taskDto1 = new TaskDto(
            UUID.randomUUID(), OffsetDateTime.parse("2026-12-16T09:30:00Z"), TaskStatus.SUCCESS,
            List.of(networkProcessFile, cracProcessFile, refprogProcessFile, virtualhubProcessFile),
            List.of(networkProcessFile, cracProcessFile, refprogProcessFile, virtualhubProcessFile),
            List.of(raoResultProcessFile),
            List.of(), List.of(), List.of()
        );

        taskDto2 = new TaskDto(
            UUID.randomUUID(), OffsetDateTime.parse("2026-12-16T10:30:00Z"), TaskStatus.SUCCESS,
            List.of(networkProcessFile, cracProcessFile, refprogProcessFile, virtualhubProcessFile),
            List.of(networkProcessFile, cracProcessFile, refprogProcessFile, virtualhubProcessFile),
            List.of(raoResultProcessFile),
            List.of(), List.of(), List.of()
        );
    }

    @Test
    void generateSuccessTest() throws IOException {
        final ByteArrayOutputStream generatedRefProg = refProgGenerator.generate(
            Set.of(taskDto1, taskDto2),
            Map.of(taskDto1, networkProcessFile, taskDto2, networkProcessFile),
            Map.of(taskDto1, raoResultProcessFile, taskDto2, raoResultProcessFile)
        );

        Assertions.assertThat(generatedRefProg).isNotNull();
        final String generatedRefProgString = generatedRefProg.toString();
        try (InputStream inputStream = getClass().getResourceAsStream("/services/refprog-export/expected-refprog.xml")) {
            final String expectedRefProgString = new String(inputStream.readAllBytes());
            Assertions.assertThat(generatedRefProgString).isEqualTo(expectedRefProgString);
        }
    }

    @Test
    void generateErrorTest() {
        final Set<TaskDto> tasksToPostProcess = Set.of(taskDto1);
        final Map<TaskDto, ProcessFileDto> cgms = Map.of(taskDto1, networkProcessFile);
        final Map<TaskDto, ProcessFileDto> raoResults = Map.of(taskDto1, raoResultProcessFile);

        Assertions.assertThatExceptionOfType(CoreCCPostProcessingInternalException.class)
            .isThrownBy(() -> refProgGenerator.generate(tasksToPostProcess, cgms, raoResults))
            .withMessage("Cannot update FR-INOR values in RefProg: timestamps size and intervals size don't match");
    }
}
