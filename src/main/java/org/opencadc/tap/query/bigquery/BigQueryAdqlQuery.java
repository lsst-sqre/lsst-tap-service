package org.opencadc.tap.query.bigquery;

import org.opencadc.tap.config.TapConfig;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import ca.nrc.cadc.tap.AdqlQuery;
import ca.nrc.cadc.tap.parser.QuerySelectDeParser;
import ca.nrc.cadc.tap.parser.converter.TableNameConverter;
import ca.nrc.cadc.tap.parser.converter.TableNameReferenceConverter;
import ca.nrc.cadc.tap.parser.converter.TopConverter;
import ca.nrc.cadc.tap.parser.navigator.ExpressionNavigator;
import ca.nrc.cadc.tap.parser.navigator.FromItemNavigator;
import ca.nrc.cadc.tap.parser.navigator.ReferenceNavigator;
import ca.nrc.cadc.tap.parser.navigator.SelectNavigator;
import ca.nrc.cadc.tap.schema.SchemaDesc;
import ca.nrc.cadc.tap.schema.TableDesc;
import net.sf.jsqlparser.util.deparser.ExpressionDeParser;
import net.sf.jsqlparser.util.deparser.SelectDeParser;
import org.apache.log4j.Logger;
import org.opencadc.tap.query.AbstractRubinAdqlQuery;
import org.opencadc.tap.query.bigquery.expression.BigQueryExpressionDeParser;
import org.opencadc.tap.query.bigquery.parser.BigQueryQuerySelectDeParser;
import org.opencadc.tap.query.bigquery.parser.converter.BigQueryBooleanConverter;
import org.opencadc.tap.query.bigquery.parser.converter.BigQueryRegionConverter;

/**
 * ADQL Query implementation for BigQuery backend.
 *
 * The core tables are always mapped from the configured TAP
 * schema name onto {@code project.dataset.table}. 
 * Additional tables (e.g. new PPDB tables) can be expose via the
 * {@code tap.table.mappings} configuration.
 */
public class BigQueryAdqlQuery extends AdqlQuery {
    private static final Logger log = Logger.getLogger(BigQueryAdqlQuery.class);

    public BigQueryAdqlQuery() {
        super();
    }

    @Override
    protected void init() {
        super.init();

        String project = TapConfig.bigQueryProject();
        String dataset = TapConfig.bigQueryDataset();
        String schemaName = TapConfig.bigQuerySchema();
        if (project == null || dataset == null) {
            throw new IllegalStateException(
                "tap.bigquery.project and tap.bigquery.dataset must be set");
        }

        log.debug("BigQuery configuration: project=" + project + ", dataset=" + dataset + ", schema=" + schemaName);
        
        // TAP-1.1 tap_schema version is encoded in table names
        TableNameConverter tnc = AbstractRubinAdqlQuery.newTapSchema11Converter();

        // BigQuery table mappings using configured project/dataset
        String prefix = String.format("`%s.%s.", project, dataset);

        tnc.put(schemaName + ".DiaObject", prefix + "DiaObject`");
        tnc.put(schemaName + ".DiaSource", prefix + "DiaSource`");
        tnc.put(schemaName + ".DiaForcedSource", prefix + "DiaForcedSource`");

        // additional table mappings configurable via phalanx values, e.g. for
        // new PPDB tables that don't warrant a code change
        AbstractRubinAdqlQuery.applyConfiguredTableMappings(tnc);

        TableNameReferenceConverter tnrc = new TableNameReferenceConverter(tnc.map);

        navigatorList.add(new TopConverter(new ExpressionNavigator(), new ReferenceNavigator(), new FromItemNavigator()));
        navigatorList.add(new SelectNavigator(new BigQueryBooleanConverter(getTables()),
                new ReferenceNavigator(), new FromItemNavigator()));
        navigatorList.add(new BigQueryRegionConverter(new ExpressionNavigator(), tnrc, tnc,
                getGeoPointTables(schemaName)));
        navigatorList.add(new SelectNavigator(new ExpressionNavigator(), tnrc, tnc));

        // TODO: add more custom query visitors here
    }

    private Map<String, TableDesc> getTables() {
        Map<String, TableDesc> tables = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (tapSchema != null) {
            for (SchemaDesc schemaDesc : tapSchema.getSchemaDescs()) {
                for (TableDesc tableDesc : schemaDesc.getTableDescs()) {
                    tables.put(tableDesc.getTableName(), tableDesc);
                }
            }
        }
        // uploads by both their TAP_UPLOAD and BigQuery names
        if (extraTables != null) {
            for (Map.Entry<String, TableDesc> entry : extraTables.entrySet()) {
                tables.put(entry.getKey(), entry.getValue());
                tables.put(entry.getValue().getTableName(), entry.getValue());
            }
        }
        return tables;
    }

    /**
     * TAP names of the tables that have a geo_point column. 
     *
     * @param schemaName the TAP schema name of the PPDB tables
     * @return the configured tables, or the DIA tables by default
     */
    static List<String> getGeoPointTables(String schemaName) {
        String configured = TapConfig.bigQueryGeoPointTables();
        if (configured == null) {
            return Arrays.asList(schemaName + ".DiaObject", schemaName + ".DiaSource",
                    schemaName + ".DiaForcedSource");
        }

        List<String> tables = new ArrayList<>();

        for (String table : configured.split(",")) {
            if (!table.trim().isEmpty()) {
                tables.add(table.trim());
            }
        }
        return tables;
    }

    /**
     * Provide implementation of expression deparser if the default (BaseExpressionDeParser)
     * is not sufficient. For example, postgresql+pg_sphere requires the PgsphereDeParser to
     * support spoint and spoly. the default is to return a new BaseExpressionDeParser.
     *
     * @param dep The SelectDeParser used.
     * @param sb  StringBuffer to write to.
     * @return ExpressionDeParser implementation.  Never null.
     */
    @Override
    protected ExpressionDeParser getExpressionDeparser(SelectDeParser dep, StringBuffer sb) {
        return new BigQueryExpressionDeParser(dep, sb);
    }

    /**
     * Provide implementation of select deparser if the default (SelectDeParser) is not sufficient.
     *
     * @return QuerySelectDeParser
     */
    @Override
    protected QuerySelectDeParser getSelectDeParser() {
        return new BigQueryQuerySelectDeParser();
    }
}
