/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.adaptor.internal;

import io.vertx.sqlclient.data.NullValue;

import java.sql.Types;

public class JdbcNull {
    private final int jdbcTypeCode;
    JdbcNull(int jdbcTypeCode) {
        this.jdbcTypeCode = jdbcTypeCode;
    }

    public NullValue toNullValue() {
        switch ( jdbcTypeCode ) {
            case Types.BOOLEAN, Types.BIT: // we misuse BIT in H5
                return NullValue.Boolean;
            case Types.VARCHAR, Types.NVARCHAR, Types.CHAR, Types.NCHAR, Types.CLOB, Types.NCLOB, Types.LONGVARCHAR, Types.LONGNVARCHAR:
                return NullValue.String;
            case Types.FLOAT, Types.DOUBLE, Types.REAL:
                return NullValue.Double;
            case Types.BIGINT:
                return NullValue.Long;
            case Types.INTEGER:
                return NullValue.Integer;
            case Types.SMALLINT, Types.TINYINT: // should really map to Byte
                return NullValue.Short;
            case Types.DECIMAL:
                return NullValue.BigDecimal;
            case Types.VARBINARY, Types.BINARY, Types.BLOB, Types.LONGVARBINARY:
                return NullValue.Buffer;
            case Types.TIMESTAMP:
                return NullValue.LocalDateTime;
            case Types.DATE:
                return NullValue.LocalDate;
            case Types.TIME:
                return NullValue.LocalTime;
            case Types.TIMESTAMP_WITH_TIMEZONE:
                return NullValue.OffsetDateTime;
            case Types.TIME_WITH_TIMEZONE:
                return NullValue.OffsetTime;
            default: return null;
        }
    }

    public int getJdbcTypeCode() {
        return jdbcTypeCode;
    }
}
