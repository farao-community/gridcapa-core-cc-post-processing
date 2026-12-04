/*
 * Copyright (c) 2026, RTE (http://www.rte-france.com)
 *  This Source Code Form is subject to the terms of the Mozilla Public
 *  License, v. 2.0. If a copy of the MPL was not distributed with this
 *  file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.farao_community.farao.core_cc_post_processing.app.services;

import com.farao_community.farao.core_cc_post_processing.app.configuration.PisaHvdcConfiguration;
import com.farao_community.farao.core_cc_post_processing.app.exception.CoreCCPostProcessingInternalException;
import com.farao_community.farao.core_cc_post_processing.app.referenceprogram.IntervalType;
import com.farao_community.farao.core_cc_post_processing.app.referenceprogram.PublicationDocument;
import com.farao_community.farao.core_cc_post_processing.app.referenceprogram.PublicationTimeSeriesType;
import com.farao_community.farao.gridcapa.task_manager.api.ProcessFileDto;
import com.farao_community.farao.gridcapa.task_manager.api.TaskDto;
import com.powsybl.iidm.network.Network;
import com.powsybl.openrao.commons.TemporalData;
import com.powsybl.openrao.commons.TemporalDataImpl;
import com.powsybl.openrao.data.crac.api.Crac;
import com.powsybl.openrao.data.crac.api.State;
import com.powsybl.openrao.data.crac.api.parameters.CracCreationParameters;
import com.powsybl.openrao.data.crac.api.parameters.JsonCracCreationParameters;
import com.powsybl.openrao.data.crac.api.rangeaction.InjectionRangeAction;
import com.powsybl.openrao.data.crac.io.fbconstraint.parameters.FbConstraintCracCreationParameters;
import com.powsybl.openrao.data.raoresult.api.RaoResult;
import com.powsybl.openrao.virtualhubs.InternalHvdc;
import com.powsybl.openrao.virtualhubs.VirtualHub;
import com.powsybl.openrao.virtualhubs.VirtualHubsConfiguration;
import jakarta.xml.bind.JAXBContext;
import jakarta.xml.bind.JAXBException;
import jakarta.xml.bind.Marshaller;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * @author Vincent Bochet {@literal <vincent.bochet at rte-france.com>}
 */
@Service
public class RefProgGenerator {
    private static final String CRAC_CREATION_PARAMETERS_JSON = "/crac/cracCreationParameters.json";
    private static final String FRANCE_COUNTRY_CODE = "FR";
    private static final String GENERATOR_NODE_NAME_FORMAT = "%s_generator";
    private static final Logger LOGGER = LoggerFactory.getLogger(RefProgGenerator.class);

    private final Marshaller refProgMarshaller;

    private final FileImporter fileImporter;
    private final List<String> pisaVirtualHubsCodes;

    public RefProgGenerator(final FileImporter fileImporter,
                            final PisaHvdcConfiguration pisaHvdcConfiguration) throws JAXBException {
        this.refProgMarshaller = JAXBContext.newInstance(PublicationDocument.class).createMarshaller();
        refProgMarshaller.setProperty(Marshaller.JAXB_FORMATTED_OUTPUT, true);

        this.fileImporter = fileImporter;
        this.pisaVirtualHubsCodes = pisaHvdcConfiguration.getVirtualHubCodes();
    }

    public ByteArrayOutputStream generate(final Set<TaskDto> tasksToPostProcess,
                                          final Map<TaskDto, ProcessFileDto> cgms,
                                          final Map<TaskDto, ProcessFileDto> raoResults) {
        // Get files and data that are common to all timestamps of the business date
        final TaskDto firstTasksToPostProcess = tasksToPostProcess.stream().findFirst().orElseThrow();
        final LocalDate businessDate = LocalDate.from(firstTasksToPostProcess.getTimestamp());
        final ProcessFileDto cracFileDto = getInputFile(firstTasksToPostProcess, "CBCORA");
        final ProcessFileDto refProgFileDto = getInputFile(firstTasksToPostProcess, "REFPROG");
        final ProcessFileDto virtualhubsFileDto = getInputFile(firstTasksToPostProcess, "VIRTUALHUBS");

        final VirtualHubsConfiguration virtualHubsConfiguration = fileImporter.importVirtualHubsConfiguration(virtualhubsFileDto);
        final List<InternalHvdc> internalHvdcs = virtualHubsConfiguration.getInternalHvdcs();
        final List<VirtualHub> virtualHubs = virtualHubsConfiguration.getVirtualHubs();
        final Map<String, String> pisaXnodeGeneratorNamesAndCountries = virtualHubs.stream()
            .filter(vh -> pisaVirtualHubsCodes.contains(vh.code()))
            .collect(Collectors.toMap(
                vh -> String.format(GENERATOR_NODE_NAME_FORMAT, vh.nodeName()),
                vh -> vh.relatedMa().code()
            ));

        final TemporalData<Double> frPisaSetpointVariations = new TemporalDataImpl<>();
        final TemporalData<Map<String, Double>> postPraPisaSetpoints = new TemporalDataImpl<>();

        // Collect data
        for (final TaskDto task : tasksToPostProcess) {
            collectTaskData(
                cgms,
                raoResults,
                task,
                internalHvdcs,
                virtualHubs,
                cracFileDto,
                pisaXnodeGeneratorNamesAndCountries,
                frPisaSetpointVariations,
                postPraPisaSetpoints
            );
        }

        return generateUpdatedRefProgXmlDocument(refProgFileDto, frPisaSetpointVariations, postPraPisaSetpoints, businessDate);
    }

    private static ProcessFileDto getInputFile(final TaskDto task, final String type) {
        return task.getInputs().stream()
            .filter(processFileDto -> processFileDto.getFileType().equals(type))
            .findFirst().orElseThrow(() -> new CoreCCPostProcessingInternalException("task dto missing " + type + " file"));
    }

    private void collectTaskData(final Map<TaskDto, ProcessFileDto> cgms,
                                 final Map<TaskDto, ProcessFileDto> raoResults,
                                 final TaskDto task,
                                 final List<InternalHvdc> internalHvdcs,
                                 final List<VirtualHub> virtualHubs,
                                 final ProcessFileDto cracFileDto,
                                 final Map<String, String> pisaXnodeGeneratorNamesCountries,
                                 final TemporalData<Double> frPisaSetpointVariations,
                                 final TemporalData<Map<String, Double>> postPraPisaSetpoints) {
        final OffsetDateTime timestamp = task.getTimestamp();
        final ProcessFileDto cgmFileDto = cgms.get(task);
        final ProcessFileDto raoResultFileDto = raoResults.get(task);

        // Network is needed to build the CRAC
        final Network network = fileImporter.importNetwork(cgmFileDto);

        // CRAC is needed to get preventive state and PiSA HVDC range actions
        final FbConstraintCracCreationParameters fbConstraintCracCreationParameters = fileImporter.getFbConstraintCracCreationParameters(
            timestamp, internalHvdcs, virtualHubs, pisaVirtualHubsCodes, network
        );
        final CracCreationParameters cracCreationParameters = getCimCracCreationParameters();
        cracCreationParameters.addExtension(FbConstraintCracCreationParameters.class, fbConstraintCracCreationParameters);
        final Crac crac = fileImporter.importCrac(cracFileDto, cracCreationParameters, network);

        // RaoResult is needed to get optimized setpoints on preventive state for each PiSA range action and know if they were activated
        final RaoResult raoResult = fileImporter.importRaoResult(raoResultFileDto, crac);

        final State preventiveState = crac.getPreventiveState();

        final AtomicReference<Double> frPisaSetpointVariation = new AtomicReference<>(0.);
        final Map<String, Double> setpointsAfterPra = new HashMap<>();

        crac.getInjectionRangeActions().stream()
            .filter(rangeAction -> pisaXnodeGeneratorNamesCountries.keySet().containsAll(rangeAction.getInjectionDistributionKeysIds().keySet()))
            .forEach(
                rangeAction ->
                    collectRangeActionData(rangeAction, raoResult, preventiveState, pisaXnodeGeneratorNamesCountries, frPisaSetpointVariation, setpointsAfterPra)
        );

        frPisaSetpointVariations.put(timestamp, frPisaSetpointVariation.get());
        postPraPisaSetpoints.put(timestamp, setpointsAfterPra);
    }

    private CracCreationParameters getCimCracCreationParameters() {
        LOGGER.info("Importing Crac Creation Parameters file: {}", CRAC_CREATION_PARAMETERS_JSON);
        return JsonCracCreationParameters.read(getClass().getResourceAsStream(CRAC_CREATION_PARAMETERS_JSON));
    }

    private static void collectRangeActionData(final InjectionRangeAction rangeAction,
                                               final RaoResult raoResult,
                                               final State preventiveState,
                                               final Map<String, String> pisaXnodeGeneratorNamesCountries,
                                               final AtomicReference<Double> frPisaSetpointVariation,
                                               final Map<String, Double> setpointsAfterPra) {
        // One range action should contain two distribution keys (corresponding to two Xnodes)
        for (final Map.Entry<String, Double> distributionKeyId : rangeAction.getInjectionDistributionKeysIds().entrySet()) {
            final String xnodeGeneratorName = distributionKeyId.getKey();
            final Double distributionKey = distributionKeyId.getValue();

            final double initialSetpoint = rangeAction.getInitialSetpoint();
            final double postPraOptimizedSetpoint = raoResult.getOptimizedSetPointOnState(preventiveState, rangeAction);

            // To compute FR-PISA exchange variation, we need the difference between optimized and initial setpoints on FR side
            if (pisaXnodeGeneratorNamesCountries.get(xnodeGeneratorName).equals(FRANCE_COUNTRY_CODE)) {
                frPisaSetpointVariation.updateAndGet(v -> v + (postPraOptimizedSetpoint - initialSetpoint) * distributionKey);
            }

            // To update PISA setpoints in RefProg, we need optimized setpoints on both sides of the HVDC, but only if the RA has been activated (else we keep existing value)
            if (raoResult.isActivatedDuringState(preventiveState, rangeAction)) {
                setpointsAfterPra.put(xnodeGeneratorName, postPraOptimizedSetpoint * distributionKey); // Xnode_generator -> setpoint
            }
        }
    }

    private ByteArrayOutputStream generateUpdatedRefProgXmlDocument(final ProcessFileDto refProgFileDto,
                                                                    final TemporalData<Double> frPisaSetpointVariations,
                                                                    final TemporalData<Map<String, Double>> postPraPisaSetpoints,
                                                                    final LocalDate businessDate) {
        try {
            // Get initial RefProg and update FR/IT/PISA values
            final PublicationDocument document = fileImporter.importNativeRefProg(refProgFileDto);
            updateRefProgXmlDocument(document, frPisaSetpointVariations, postPraPisaSetpoints);

            // Export updated RefProg
            final ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
            refProgMarshaller.marshal(document, outputStream);
            return outputStream;
        } catch (final JAXBException e) {
            throw new CoreCCPostProcessingInternalException(String.format("Cannot generate updated RefProg for business date %s", businessDate), e);
        }
    }

    private static void updateRefProgXmlDocument(final PublicationDocument publicationDocument,
                                                 final TemporalData<Double> frPisaSetpointVariations,
                                                 final TemporalData<Map<String, Double>> postPraPisaSetpoints) {
        for (final PublicationTimeSeriesType pubTS : publicationDocument.getPublicationTimeSeries()) {
            final String timeSeriesIdentification = pubTS.getTimeSeriesIdentification().getV();
            // TODO Ideally, have the timeSeriesIdentification->xnode association in configuration instead of hardcoded
            switch (timeSeriesIdentification) {
                case "FR-INOR" -> updateFrItValues(pubTS, frPisaSetpointVariations);

                case "INOR-FR_IT_SAV_PIE" -> updatePisaValues(pubTS, postPraPisaSetpoints, "XFG.IL11_generator");
                case "FR-FR_FR_SAV_PIE" -> updatePisaValues(pubTS, postPraPisaSetpoints, "XFG.IL12_generator");
                case "INOR-FR_IT_SAV_PIE2" -> updatePisaValues(pubTS, postPraPisaSetpoints, "XFG.IL21_generator");
                case "FR-FR_FR_SAV_PIE2" -> updatePisaValues(pubTS, postPraPisaSetpoints, "XFG.IL22_generator");

                default -> {
                    // Nothing to do for non FR-IT exchanges
                }
            }
        }
    }

    private static void updateFrItValues(final PublicationTimeSeriesType pubTS,
                                         final TemporalData<Double> frPisaSetpointVariations) {
        final List<OffsetDateTime> sortedTimestamps = frPisaSetpointVariations.getTimestamps();
        final List<IntervalType> intervals = pubTS.getPeriod().getFirst().getInterval();

        // There should be one interval for each timestamp
        if (sortedTimestamps.size() == intervals.size()) {
            throw new CoreCCPostProcessingInternalException(
                "Cannot update FR-IT values in RefProg: timestamps size and intervals size don't match"
            );
        }

        // TODO Should we check that timestamp matches interval or do we trust input data?
        //  final Map<Integer, Interval> positionsMap = IntervalUtil.getPositionsMap(periodType.getTimeInterval().getV());

        // For each interval, we update the setpoint if needed
        for (int i = 0; i < intervals.size(); i++) {
            final IntervalType interval = intervals.get(i);
            final OffsetDateTime timestamp = sortedTimestamps.get(i);
            final double initialValue = interval.getQty().getV().doubleValue();
            // One variation is added for each timestamp in frPisaSetpointVariations (see code of generate() method), even if the variation is 0, so we throw if no data corresponds to timestamp
            final double frPisaSetpointVariation = frPisaSetpointVariations.getData(timestamp)
                .orElseThrow(() -> new CoreCCPostProcessingInternalException(
                    String.format("Cannot update FR-IT values in RefProg: missing setpoint variation for timestamp %s", timestamp))
                );
            final double newValue = initialValue - frPisaSetpointVariation;

            interval.getQty().setV(BigDecimal.valueOf(newValue));
        }
    }

    private static void updatePisaValues(final PublicationTimeSeriesType pubTS,
                                         final TemporalData<Map<String, Double>> postPraPisaSetpoints,
                                         final String xnodeGeneratorName) {
        final List<OffsetDateTime> sortedTimestamps = postPraPisaSetpoints.getTimestamps();
        final List<IntervalType> intervals = pubTS.getPeriod().getFirst().getInterval();

        // There should be one interval for each timestamp
        if (sortedTimestamps.size() == intervals.size()) {
            throw new CoreCCPostProcessingInternalException(
                "Cannot update PISA values in RefProg: timestamps size and intervals size don't match"
            );
        }

        // For each interval, we update the setpoint if needed
        for (int i = 0; i < intervals.size(); i++) {
            final IntervalType interval = intervals.get(i);
            final OffsetDateTime timestamp = sortedTimestamps.get(i);
            final double initialValue = interval.getQty().getV().doubleValue();
            // One Map is added for each timestamp in postPraPisaSetpoints (see code of generate() method), even if the Map is empty, so we throw if no data corresponds to timestamp
            final double newValue = postPraPisaSetpoints.getData(timestamp)
                .orElseThrow(() -> new CoreCCPostProcessingInternalException(
                    String.format("Cannot update PISA values in RefProg: missing postPra setpoint for timestamp %s", timestamp))
                )
                .entrySet().stream()
                .filter(entry -> entry.getKey().equals(xnodeGeneratorName)) // Key is defined in Core CC post-processing's code as Xnode's generator name
                .mapToDouble(Map.Entry::getValue)
                .findFirst().orElse(initialValue);

            // If a new value was provided for the Xnode, use it. Else, keep initial value.
            interval.getQty().setV(BigDecimal.valueOf(newValue));
        }
    }
}
