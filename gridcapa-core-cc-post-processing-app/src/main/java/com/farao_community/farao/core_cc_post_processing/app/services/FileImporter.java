/*
 * Copyright (c) 2026, RTE (http://www.rte-france.com)
 *  This Source Code Form is subject to the terms of the Mozilla Public
 *  License, v. 2.0. If a copy of the MPL was not distributed with this
 *  file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.farao_community.farao.core_cc_post_processing.app.services;

import com.farao_community.farao.core_cc_post_processing.app.exception.CoreCCPostProcessingInternalException;
import com.farao_community.farao.core_cc_post_processing.app.referenceprogram.PublicationDocument;
import com.farao_community.farao.gridcapa.task_manager.api.ProcessFileDto;
import com.farao_community.farao.gridcapa_core_cc.api.resource.CoreCCMetadata;
import com.farao_community.farao.gridcapa_core_cc.common.services.CoreUcteNetworkImporter;
import com.farao_community.farao.minio_adapter.starter.MinioAdapter;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.powsybl.iidm.network.Network;
import com.powsybl.openrao.data.crac.api.Crac;
import com.powsybl.openrao.data.crac.api.CracCreationContext;
import com.powsybl.openrao.data.crac.api.parameters.CracCreationParameters;
import com.powsybl.openrao.data.crac.io.fbconstraint.FbConstraintImporter;
import com.powsybl.openrao.data.crac.io.fbconstraint.parameters.FbConstraintCracCreationParameters;
import com.powsybl.openrao.data.crac.io.fbconstraint.xsd.FlowBasedConstraintDocument;
import com.powsybl.openrao.data.raoresult.api.RaoResult;
import com.powsybl.openrao.virtualhubs.InternalHvdc;
import com.powsybl.openrao.virtualhubs.VirtualHub;
import com.powsybl.openrao.virtualhubs.VirtualHubsConfiguration;
import com.powsybl.openrao.virtualhubs.xml.XmlVirtualHubsConfiguration;
import jakarta.xml.bind.JAXBContext;
import jakarta.xml.bind.JAXBException;
import jakarta.xml.bind.Unmarshaller;
import org.apache.commons.io.IOUtils;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.List;

/**
 * @author Vincent Bochet {@literal <vincent.bochet at rte-france.com>}
 */
@Service
public class FileImporter {
    private final CoreUcteNetworkImporter coreUcteNetworkImporter;
    private final MinioAdapter minioAdapter;
    private final Unmarshaller publicationDocumentUnmarshaller;
    private final Unmarshaller fbConstraintDocumentUnmarshaller;

    public FileImporter(final CoreUcteNetworkImporter coreUcteNetworkImporter, final MinioAdapter minioAdapter) throws JAXBException {
        this.coreUcteNetworkImporter = coreUcteNetworkImporter;
        this.minioAdapter = minioAdapter;

        this.publicationDocumentUnmarshaller = JAXBContext.newInstance(PublicationDocument.class).createUnmarshaller();
        this.fbConstraintDocumentUnmarshaller = JAXBContext.newInstance(FlowBasedConstraintDocument.class).createUnmarshaller();
    }

    public Network importNetwork(final ProcessFileDto cgmProcessFile, final List<VirtualHub> virtualHubs) {
        try (final InputStream networkInputStream = minioAdapter.getFileFromFullPath(cgmProcessFile.getFilePath())) {
            return coreUcteNetworkImporter.loadNetwork(cgmProcessFile.getFilename(), networkInputStream, virtualHubs);
        } catch (final IOException e) {
            throw new CoreCCPostProcessingInternalException(
                String.format("Exception occurred during import of network %s", cgmProcessFile.getFilename()),
                e
            );
        }
    }

    public FbConstraintCracCreationParameters getFbConstraintCracCreationParameters(final OffsetDateTime timestamp,
                                                                                    final List<InternalHvdc> internalHvdcs,
                                                                                    final List<VirtualHub> virtualHubs,
                                                                                    final List<String> pisaVirtualHubsCodes,
                                                                                    final Network network) {
        final FbConstraintCracCreationParameters fbConstraintCracCreationParameters = new FbConstraintCracCreationParameters();
        fbConstraintCracCreationParameters.setTimestamp(timestamp);
        fbConstraintCracCreationParameters.addHvdcElementsFromInternalHvdcs(internalHvdcs);
        fbConstraintCracCreationParameters.addHvdcElementsFromVirtualHubs(virtualHubs, pisaVirtualHubsCodes, network);
        return fbConstraintCracCreationParameters;
    }

    public CracCreationContext importCracCreationContext(final ProcessFileDto cracFileDto,
                                                         final CracCreationParameters cracCreationParameters,
                                                         final Network network) {
        try (final InputStream cracInputStream = minioAdapter.getFileFromFullPath(cracFileDto.getFilePath())) {
            return new FbConstraintImporter().importData(cracInputStream, cracCreationParameters, network);
        } catch (final Exception e) {
            throw new CoreCCPostProcessingInternalException(
                String.format("Exception occurred during import of CRAC file %s", cracFileDto.getFilename()),
                e
            );
        }
    }

    public Crac importCrac(final ProcessFileDto cracFileDto,
                           final CracCreationParameters cracCreationParameters,
                           final Network network) {
        final CracCreationContext cracCreationContext = importCracCreationContext(cracFileDto, cracCreationParameters, network);
        return cracCreationContext.getCrac();
    }

    public FlowBasedConstraintDocument importNativeCrac(ProcessFileDto cracFileDto) {
        try (final InputStream cracInputStream = minioAdapter.getFileFromFullPath(cracFileDto.getFilePath())) {
            return (FlowBasedConstraintDocument) fbConstraintDocumentUnmarshaller.unmarshal(cracInputStream);
        } catch (final JAXBException | IOException e) {
            throw new CoreCCPostProcessingInternalException(
                String.format("Exception occurred during native import of CRAC file %s", cracFileDto.getFilename()),
                e
            );
        }
    }

    public PublicationDocument importNativeRefProg(final ProcessFileDto refProgFileDto) {
        try (final InputStream refProgInputStream = minioAdapter.getFileFromFullPath(refProgFileDto.getFilePath())) {
            return (PublicationDocument) publicationDocumentUnmarshaller.unmarshal(refProgInputStream);
        } catch (final IOException | JAXBException e) {
            throw new CoreCCPostProcessingInternalException(
                String.format("Exception occurred during import of RefProg file %s", refProgFileDto.getFilename()),
                e
            );
        }
    }

    public VirtualHubsConfiguration importVirtualHubsConfiguration(final ProcessFileDto virtualHubsFileDto) {
        try (final InputStream virtualHubsInputStream = minioAdapter.getFileFromFullPath(virtualHubsFileDto.getFilePath())) {
            return XmlVirtualHubsConfiguration.importConfiguration(virtualHubsInputStream);
        } catch (final Exception e) {
            throw new CoreCCPostProcessingInternalException(
                String.format("Exception occurred during import of VirtualHubs configuration file %s", virtualHubsFileDto.getFilename()),
                e
            );
        }
    }

    public RaoResult importRaoResult(final ProcessFileDto raoResultProcessFile,
                                     final Crac crac) {
        try (final InputStream raoResultInputStream = minioAdapter.getFileFromFullPath(raoResultProcessFile.getFilePath())) {
            return RaoResult.read(raoResultInputStream, crac);
        } catch (final IOException e) {
            throw new CoreCCPostProcessingInternalException(
                String.format("Exception occurred during import of RAO result file %s", raoResultProcessFile.getFilename()),
                e
            );
        }
    }

    public CoreCCMetadata importTaskMetadata(final ProcessFileDto metadataProcessFile) {
        try (final InputStream metadataInputStream = minioAdapter.getFileFromFullPath(metadataProcessFile.getFilePath())) {
            return new ObjectMapper().readValue(IOUtils.toString(metadataInputStream, StandardCharsets.UTF_8), CoreCCMetadata.class);
        } catch (final IOException e) {
            throw new CoreCCPostProcessingInternalException(
                String.format("Exception occurred during import of task metadata %s", metadataProcessFile.getFilename()),
                e
            );
        }
    }
}
