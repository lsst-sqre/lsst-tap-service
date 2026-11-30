package org.opencadc.tap.query.bigquery.parser.converter;

import ca.nrc.cadc.tap.parser.ParserUtil;
import ca.nrc.cadc.tap.parser.navigator.ExpressionNavigator;
import ca.nrc.cadc.tap.parser.navigator.SelectNavigator;
import ca.nrc.cadc.tap.schema.ColumnDesc;
import ca.nrc.cadc.tap.schema.TableDesc;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.NotEqualsTo;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import org.opencadc.tap.query.bigquery.expression.BigQueryKeywordExpression;

public class BigQueryBooleanConverter extends ExpressionNavigator {

    private final Map<String, TableDesc> tables;

    public BigQueryBooleanConverter(Map<String, TableDesc> tables) {
        this.tables = tables;
    }

    @Override
    public ExpressionNavigator clone() {
        return new BigQueryBooleanConverter(tables);
    }

    @Override
    public void visit(EqualsTo expression) {
        convert(expression);
        super.visit(expression);
    }

    @Override
    public void visit(NotEqualsTo expression) {
        convert(expression);
        super.visit(expression);
    }

    @Override
    public void visit(InExpression expression) {
        if (isBooleanColumn(expression.getLeftExpression())
                && expression.getItemsList() instanceof ExpressionList) {

            ExpressionList items = (ExpressionList) expression.getItemsList();
            List<Expression> values = new ArrayList<>();
            for (Object item : items.getExpressions()) {
                Expression value = toBoolean((Expression) item);
                if (value == null) {
                    values = null;
                    break;
                }
                values.add(value);
            }
            if (values != null) {
                items.setExpressions(values);
            }
        }
        super.visit(expression);
    }

    private void convert(BinaryExpression expression) {
        if (isBooleanColumn(expression.getLeftExpression())) {
            Expression value = toBoolean(expression.getRightExpression());
            if (value != null) {
                expression.setRightExpression(value);
            }
        } else if (isBooleanColumn(expression.getRightExpression())) {
            Expression value = toBoolean(expression.getLeftExpression());
            if (value != null) {
                expression.setLeftExpression(value);
            }
        }
    }

    private static Expression toBoolean(Expression expression) {
        String value;
        if (expression instanceof LongValue) {
            value = Long.toString(((LongValue) expression).getValue());
        } else if (expression instanceof StringValue) {
            value = ((StringValue) expression).getValue();
        } else {
            return null;
        }

        switch (value.toLowerCase()) {
            case "1":
            case "t":
            case "true":
                return new BigQueryKeywordExpression("TRUE");
            case "0":
            case "f":
            case "false":
                return new BigQueryKeywordExpression("FALSE");
            default:
                return null;
        }
    }

    private boolean isBooleanColumn(Expression expression) {
        if (!(expression instanceof Column)) {
            return false;
        }
        ColumnDesc columnDesc = findColumn((Column) expression);
        return columnDesc != null && columnDesc.getDatatype() != null
                && "boolean".equals(columnDesc.getDatatype().getDatatype());
    }

    private ColumnDesc findColumn(Column column) {
        SelectNavigator selectNavigator = getSelectNavigator();
        if (tables == null || selectNavigator == null || selectNavigator.getPlainSelect() == null) {
            return null;
        }

        String name = unquote(column.getColumnName());
        String reference = isQualified(column) ? unquote(column.getTable().getWholeTableName()) : null;

        ColumnDesc found = null;
        for (Table table : ParserUtil.getFromTableList(selectNavigator.getPlainSelect())) {
            if (reference != null && !refersTo(reference, table)) {
                continue;
            }
            TableDesc tableDesc = tables.get(unquote(table.getWholeTableName()));
            if (tableDesc == null) {
                continue;
            }
            for (ColumnDesc columnDesc : tableDesc.getColumnDescs()) {
                if (name.equalsIgnoreCase(columnDesc.getColumnName())) {
                    if (found != null) {
                        return null;
                    }
                    found = columnDesc;
                }
            }
        }
        return found;
    }

    private static boolean refersTo(String reference, Table table) {
        return reference.equalsIgnoreCase(unquote(table.getAlias()))
                || reference.equalsIgnoreCase(unquote(table.getWholeTableName()))
                || (table.getAlias() == null && reference.equalsIgnoreCase(unquote(table.getName())));
    }

    private static String unquote(String name) {
        return name == null ? null : name.replace("\"", "");
    }

    private static boolean isQualified(Column column) {
        return column.getTable() != null && column.getTable().getName() != null;
    }
}
