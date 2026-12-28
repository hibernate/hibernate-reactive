/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.provider.service;

import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.util.Map;

import org.hibernate.boot.model.naming.Identifier;
import org.hibernate.dialect.OracleDialect;
import org.hibernate.engine.config.spi.ConfigurationService;
import org.hibernate.engine.jdbc.env.spi.IdentifierHelper;
import org.hibernate.engine.jdbc.env.spi.JdbcEnvironment;
import org.hibernate.service.ServiceRegistry;
import org.hibernate.tool.schema.extract.spi.ExtractionContext;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The schema and the table names must be bound as parameters in the query that extracts the foreign keys,
 * so that a name with a quote is data and cannot change the query.
 * <p>
 * It doesn't need a database: the query is captured before running it.
 */
public class OracleImportedKeysQueryTest {

	private static final String NAME_WITH_QUOTE = "x' or '1'='1";

	private String sql;
	private Object[] parameters;

	@Test
	public void testSchemaAndTableAreBound() throws SQLException {
		extractor().processImportedKeysResultSet( null, NAME_WITH_QUOTE, "other", resultSet -> null );

		assertThat( sql ).doesNotContain( NAME_WITH_QUOTE ).doesNotContain( "x'" );
		// The schema and the table are used twice in the query
		assertThat( parameters ).containsExactly( NAME_WITH_QUOTE, "other", NAME_WITH_QUOTE, "other" );
	}

	private OracleSqlReactiveInformationExtractorImpl extractor() {
		// The constructor reads the settings (the default value is the last argument) and the dialect
		final ConfigurationService configuration = proxy( ConfigurationService.class, (method, args) -> {
			switch ( method.getName() ) {
				case "getSetting":
					return args[2];
				case "getSettings":
					return Map.of();
				default:
					return null;
			}
		} );
		final ServiceRegistry registry = proxy( ServiceRegistry.class, (method, args) ->
				method.getName().equals( "requireService" ) ? configuration : null );
		// The labels of the result set are normalized with the identifier helper
		final IdentifierHelper identifierHelper = proxy( IdentifierHelper.class, (method, args) ->
				method.getName().equals( "toMetaDataObjectName" ) ? ( (Identifier) args[0] ).getText() : null );
		final JdbcEnvironment environment = proxy( JdbcEnvironment.class, (method, args) -> {
			switch ( method.getName() ) {
				case "getDialect":
					return new OracleDialect();
				case "getIdentifierHelper":
					return identifierHelper;
				default:
					return null;
			}
		} );
		final ExtractionContext context = proxy( ExtractionContext.class, (method, args) -> {
			switch ( method.getName() ) {
				case "getServiceRegistry":
					return registry;
				case "getJdbcEnvironment":
					return environment;
				case "getQueryResults":
					sql = (String) args[0];
					parameters = (Object[]) args[1];
					return null;
				default:
					return null;
			}
		} );
		return new OracleSqlReactiveInformationExtractorImpl( context );
	}

	private interface Handler {
		Object invoke(java.lang.reflect.Method method, Object[] args);
	}

	@SuppressWarnings("unchecked")
	private static <T> T proxy(Class<T> type, Handler handler) {
		return (T) Proxy.newProxyInstance(
				OracleImportedKeysQueryTest.class.getClassLoader(),
				new Class<?>[] { type },
				(proxy, method, args) -> handler.invoke( method, args )
		);
	}
}
