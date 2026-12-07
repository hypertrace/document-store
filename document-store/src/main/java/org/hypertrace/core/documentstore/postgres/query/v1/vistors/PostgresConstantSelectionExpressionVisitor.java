package org.hypertrace.core.documentstore.postgres.query.v1.vistors;

import org.hypertrace.core.documentstore.expression.impl.ConstantExpression;
import org.hypertrace.core.documentstore.postgres.query.v1.PostgresQueryParser;

/**
 * Renders a {@link ConstantExpression} that is selected as a value, for example a fixed label such
 * as {@code SELECT 'API' AS "entityType"}.
 *
 * <p>This is only wired into the {@code SELECT} list. Constants anywhere else (filter operands,
 * aggregate arguments such as {@code COUNT(1)}, group-by) keep going through their existing
 * visitors, so their behavior is unchanged.
 *
 * <p>The value is inlined rather than bound as a parameter so that it appears verbatim in the
 * select list. Strings are single-quoted with embedded quotes doubled, which is the complete escape
 * for a standard-conforming string literal. Only strings, finite numbers and booleans are
 * supported; any other constant keeps failing with {@link UnsupportedOperationException} as before.
 */
public class PostgresConstantSelectionExpressionVisitor
    extends PostgresSelectTypeExpressionVisitor {

  public PostgresConstantSelectionExpressionVisitor(
      final PostgresSelectTypeExpressionVisitor baseVisitor) {
    super(baseVisitor);
  }

  @Override
  public PostgresQueryParser getPostgresQueryParser() {
    return baseVisitor.getPostgresQueryParser();
  }

  @Override
  public String visit(final ConstantExpression expression) {
    final Object value = expression.getValue();

    if (value instanceof String) {
      final String string = (String) value;
      if (string.indexOf('\0') >= 0) {
        throw new IllegalArgumentException("A NUL character cannot be selected as a constant");
      }
      return "'" + string.replace("'", "''") + "'";
    }

    if (value instanceof Boolean) {
      return value.toString();
    }

    if (value instanceof Number) {
      if (value instanceof Double && !Double.isFinite((Double) value)
          || value instanceof Float && !Float.isFinite((Float) value)) {
        throw new IllegalArgumentException("A non-finite number cannot be selected as a constant");
      }
      return value.toString();
    }

    return super.visit(expression);
  }
}
