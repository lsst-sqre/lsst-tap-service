
/*
 ************************************************************************
 *******************  CANADIAN ASTRONOMY DATA CENTRE  *******************
 **************  CENTRE CANADIEN DE DONNÉES ASTRONOMIQUES  **************
 *
 *  (c) 2018.                            (c) 2018.
 *  Government of Canada                 Gouvernement du Canada
 *  National Research Council            Conseil national de recherches
 *  Ottawa, Canada, K1A 0R6              Ottawa, Canada, K1A 0R6
 *  All rights reserved                  Tous droits réservés
 *
 *  NRC disclaims any warranties,        Le CNRC dénie toute garantie
 *  expressed, implied, or               énoncée, implicite ou légale,
 *  statutory, of any kind with          de quelque nature que ce
 *  respect to the software,             soit, concernant le logiciel,
 *  including without limitation         y compris sans restriction
 *  any warranty of merchantability      toute garantie de valeur
 *  or fitness for a particular          marchande ou de pertinence
 *  purpose. NRC shall not be            pour un usage particulier.
 *  liable in any event for any          Le CNRC ne pourra en aucun cas
 *  damages, whether direct or           être tenu responsable de tout
 *  indirect, special or general,        dommage, direct ou indirect,
 *  consequential or incidental,         particulier ou général,
 *  arising from the use of the          accessoire ou fortuit, résultant
 *  software.  Neither the name          de l'utilisation du logiciel. Ni
 *  of the National Research             le nom du Conseil National de
 *  Council of Canada nor the            Recherches du Canada ni les noms
 *  names of its contributors may        de ses  participants ne peuvent
 *  be used to endorse or promote        être utilisés pour approuver ou
 *  products derived from this           promouvoir les produits dérivés
 *  software without specific prior      de ce logiciel sans autorisation
 *  written permission.                  préalable et particulière
 *                                       par écrit.
 *
 *  This file is part of the             Ce fichier fait partie du projet
 *  OpenCADC project.                    OpenCADC.
 *
 *  OpenCADC is free software:           OpenCADC est un logiciel libre ;
 *  you can redistribute it and/or       vous pouvez le redistribuer ou le
 *  modify it under the terms of         modifier suivant les termes de
 *  the GNU Affero General Public        la "GNU Affero General Public
 *  License as published by the          License" telle que publiée
 *  Free Software Foundation,            par la Free Software Foundation
 *  either version 3 of the              : soit la version 3 de cette
 *  License, or (at your option)         licence, soit (à votre gré)
 *  any later version.                   toute version ultérieure.
 *
 *  OpenCADC is distributed in the       OpenCADC est distribué
 *  hope that it will be useful,         dans l'espoir qu'il vous
 *  but WITHOUT ANY WARRANTY;            sera utile, mais SANS AUCUNE
 *  without even the implied             GARANTIE : sans même la garantie
 *  warranty of MERCHANTABILITY          implicite de COMMERCIALISABILITÉ
 *  or FITNESS FOR A PARTICULAR          ni d'ADÉQUATION À UN OBJECTIF
 *  PURPOSE.  See the GNU Affero         PARTICULIER. Consultez la Licence
 *  General Public License for           Générale Publique GNU Affero
 *  more details.                        pour plus de détails.
 *
 *  You should have received             Vous devriez avoir reçu une
 *  a copy of the GNU Affero             copie de la Licence Générale
 *  General Public License along         Publique GNU Affero avec
 *  with OpenCADC.  If not, see          OpenCADC ; si ce n'est
 *  <http://www.gnu.org/licenses/>.      pas le cas, consultez :
 *                                       <http://www.gnu.org/licenses/>.
 *
 *
 ************************************************************************
 */

package org.opencadc.tap.schema;

import ca.nrc.cadc.tap.schema.FunctionDesc;
import ca.nrc.cadc.tap.schema.TapDataType;
import ca.nrc.cadc.tap.schema.TapSchemaDAO;
import java.util.List;
import org.apache.log4j.Logger;
import org.opencadc.tap.config.Backend;

/**
 * RubinTapSchemaDAO extends the base TapSchemaDAO with Rubin/LSST-specific
 * function whitelists. The standard SQL helpers are advertised for every
 * backend; the QServ spatial and SciSQL UDFs are only advertised when the
 * service is actually backed by QServ.
 */
public class RubinTapSchemaDAO extends TapSchemaDAO {
    private static final Logger log = Logger.getLogger(RubinTapSchemaDAO.class);
    /**
     * Get white-list of supported functions. TAP implementors that want to allow
     * additional functions to be used in queries to be used should override this
     * method, call <code>super.getFunctionDescs()</code>, and then add additional
     * FunctionDesc descriptors to the list before returning it.
     *
     * @return white list of allowed functions
     */
    @Override
    protected List<FunctionDesc> getFunctionDescs() {
        final List<FunctionDesc> functionDescs = super.getFunctionDescs();

        functionDescs.add(new FunctionDesc("SUBSTRING", TapDataType.CHAR));
        functionDescs.add(new FunctionDesc("SUBSTR", TapDataType.CHAR));
        functionDescs.add(new FunctionDesc("TO_CHAR", TapDataType.CHAR));
        functionDescs.add(new FunctionDesc("TO_NUMBER", TapDataType.DOUBLE));

        // SQL Date functions.
        functionDescs.add(new FunctionDesc("TO_DATE", TapDataType.TIMESTAMP));
        functionDescs.add(new FunctionDesc("COALESCE", TapDataType.FUNCTION_ARG));
        functionDescs.add(new FunctionDesc("CONCAT", TapDataType.CHAR));
        functionDescs.add(new FunctionDesc("PI", TapDataType.DOUBLE));

        // QServ spatial and SciSQL UDFs are only available on a QServ backend.
        if (Backend.currentOrDefault(Backend.QSERV) != Backend.QSERV) {
            log.debug("non-QServ backend, skipping QServ/SciSQL function whitelist");
            return functionDescs;
        }

        // QServ specific functions.
        functionDescs.add(new FunctionDesc("qserv_areaspec_box", TapDataType.INTEGER));
        functionDescs.add(new FunctionDesc("qserv_areaspec_circle", TapDataType.INTEGER));
        functionDescs.add(new FunctionDesc("qserv_areaspec_ellipse", TapDataType.INTEGER));
        functionDescs.add(new FunctionDesc("qserv_areaspec_poly", TapDataType.INTEGER));

        // SciSQL functions: https://lsst-web.ncsa.illinois.edu/schema/sciSQL/
        // SciSQL Spherical Geometry functions.
        functionDescs.add(new FunctionDesc("scisql_angSep", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_s2CPolyHtmRanges", TapDataType.STRING));
        functionDescs.add(new FunctionDesc("scisql_s2CPolyToBin", TapDataType.STRING));
        functionDescs.add(new FunctionDesc("scisql_s2CircleHtmRanges", TapDataType.STRING));
        functionDescs.add(new FunctionDesc("scisql_s2HtmId", TapDataType.LONG));
        functionDescs.add(new FunctionDesc("scisql_s2HtmLevel", TapDataType.INTEGER));
        functionDescs.add(new FunctionDesc("scisql_s2PtInBox", TapDataType.INTEGER));
        functionDescs.add(new FunctionDesc("scisql_s2PtInCPoly", TapDataType.INTEGER));
        functionDescs.add(new FunctionDesc("scisql_s2PtInCircle", TapDataType.INTEGER));
        functionDescs.add(new FunctionDesc("scisql_s2PtInEllipse", TapDataType.INTEGER));

        // SciSQL Photometry functions
        functionDescs.add(new FunctionDesc("scisql_abMagToDn", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_abMagToDnSigma", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_abMagToFlux", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_abMagToFluxSigma", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_abMagToNanojansky", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_abMagToNanojanskySigma", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_dnToAbMag", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_dnToAbMagSigma", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_dnToFlux", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_dnToFluxSigma", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_fluxToAbMag", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_fluxToAbMagSigma", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_fluxToDn", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_fluxToDnSigma", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_nanojanskyToAbMag", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_nanojanskyToAbMagSigma", TapDataType.DOUBLE));

        // SciSQL Statistics
        functionDescs.add(new FunctionDesc("scisql_median", TapDataType.DOUBLE));
        functionDescs.add(new FunctionDesc("scisql_percentile", TapDataType.DOUBLE));

        // SciSQL misc
        functionDescs.add(new FunctionDesc("scisql_getVersion", TapDataType.CHAR));
        return functionDescs;
    }
}
