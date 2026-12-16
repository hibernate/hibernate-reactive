/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.types;

import java.io.Serializable;
import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;

import org.hibernate.type.descriptor.WrapperOptions;
import org.hibernate.usertype.UserType;

public class BigDecimalAsString implements UserType<BigDecimal> {

	@Override
	public int getSqlType() {
		return Types.VARCHAR;
	}

	@Override
	public Class<BigDecimal> returnedClass() {
		return BigDecimal.class;
	}

	@Override
	public boolean equals(BigDecimal x, BigDecimal y) {
		// Compare the values, not the scales: 1.0 and 1.00 are equal
		return x == null ? y == null : y != null && x.compareTo( y ) == 0;
	}

	@Override
	public int hashCode(BigDecimal x) {
		// Consistent with equals(): 1.0 and 1.00 have the same hash code
		return x == null ? 0 : x.stripTrailingZeros().hashCode();
	}

	@Override
	public BigDecimal nullSafeGet(ResultSet rs, int position, WrapperOptions options) throws SQLException {
		String string = rs.getString( position );
		return string == null || rs.wasNull() ? null : new BigDecimal( string );
	}

	@Override
	public void nullSafeSet(PreparedStatement st, BigDecimal value, int position, WrapperOptions options)
			throws SQLException {
		if ( value == null ) {
			st.setNull( position, Types.VARCHAR );
		}
		else {
			st.setString( position, value.toString() );
		}
	}

	@Override
	public BigDecimal deepCopy(BigDecimal value) {
		return value;
	}

	@Override
	public boolean isMutable() {
		return false;
	}

	@Override
	public Serializable disassemble(BigDecimal value) {
		return value;
	}

	@Override
	public BigDecimal assemble(Serializable cached, Object owner) {
		return (BigDecimal) cached;
	}

	@Override
	public BigDecimal replace(BigDecimal detached, BigDecimal managed, Object owner) {
		return detached;
	}
}
