/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.sql.results.internal;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.CompletionStage;

import org.hibernate.JDBCException;
import org.hibernate.engine.jdbc.spi.JdbcServices;
import org.hibernate.sql.results.jdbc.spi.JdbcValuesMetadata;
import org.hibernate.type.BasicType;
import org.hibernate.type.descriptor.java.JavaType;
import org.hibernate.type.spi.TypeConfiguration;


/**
 * @see org.hibernate.sql.results.jdbc.internal.ResultSetAccess
 */
public interface ReactiveResultSetAccess extends JdbcValuesMetadata {
	CompletionStage<ResultSet> getReactiveResultSet();
	CompletionStage<Integer> getReactiveColumnCount();

	CompletionStage<JdbcValuesMetadata> resolveJdbcValueMetadata();

	ResultSet getResultSet();

	JdbcServices getJdbcServices();

	void release();

	/**
	 * The estimate for the amount of results that can be expected for pre-sizing collections.
	 * May return zero or negative values if the count can not be reasonably estimated.
	 * @since 6.6
	 */
	int getResultCountEstimate();

	int getColumnCount();

	JDBCException convertSqlException(SQLException e, String message);

	int resolveColumnPosition(String columnName);

	String resolveColumnName(int position);

	@Override
	<J> BasicType<J> resolveType(int position, JavaType<J> explicitJavaType, TypeConfiguration typeConfiguration);
}
