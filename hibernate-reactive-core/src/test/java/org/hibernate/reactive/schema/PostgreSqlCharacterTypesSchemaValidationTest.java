/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.schema;

import java.util.concurrent.CompletionStage;
import java.util.stream.Stream;

import org.hibernate.cfg.Configuration;
import org.hibernate.reactive.BaseReactiveTest;
import org.hibernate.reactive.annotations.EnabledFor;
import org.hibernate.reactive.provider.Settings;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.hibernate.cfg.SchemaToolingSettings.HBM2DDL_JDBC_METADATA_EXTRACTOR_STRATEGY;
import static org.hibernate.reactive.containers.DatabaseConfiguration.DBType.COCKROACHDB;
import static org.hibernate.reactive.containers.DatabaseConfiguration.DBType.POSTGRESQL;
import static org.hibernate.tool.schema.JdbcMetadataAccessStrategy.GROUPED;
import static org.hibernate.tool.schema.JdbcMetadataAccessStrategy.INDIVIDUALLY;

/**
 * Schema validation of character columns that the application created with SQL.
 * <p>
 * Unlike {@link SchemaValidationTest}, Hibernate doesn't create the table,
 * so a {@code String} attribute can be on a {@code text} column.
 * Hibernate ORM expects {@code varchar(255)} for it. Over JDBC, the validation accepts the column
 * because PgJDBC reports {@code text} as {@code Types.VARCHAR}.
 * The {@code varchar} and {@code char} columns check that the other character types still pass.
 */
@EnabledFor(value = { POSTGRESQL, COCKROACHDB })
public class PostgreSqlCharacterTypesSchemaValidationTest extends BaseReactiveTest {

	static Stream<String> strategies() {
		return Stream.of( INDIVIDUALLY.toString(), GROUPED.toString() );
	}

	@Override
	public void before(VertxTestContext context) {
		// Do nothing, each test creates its own factories
	}

	@AfterEach
	@Override
	public void after(VertxTestContext context) {
		super.after( context );
		closeFactory( context );
	}

	@ParameterizedTest
	@MethodSource("strategies")
	@Timeout(value = 10, timeUnit = MINUTES)
	public void testValidationSucceeds(String strategy, VertxTestContext context) {
		test( context, createTable()
				.thenCompose( v -> {
					Configuration validateConf = constructConfiguration( "validate", strategy );
					validateConf.addAnnotatedClass( CharacterTypes.class );
					return setupSessionFactory( validateConf );
				} )
		);
	}

	private CompletionStage<Void> createTable() {
		return setupSessionFactory( constructConfiguration( "none", INDIVIDUALLY.toString() ) )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.createNativeQuery( "drop table if exists " + CharacterTypes.TABLE_NAME ).executeUpdate()
						.thenCompose( i -> s.createNativeQuery( "create table " + CharacterTypes.TABLE_NAME + " ("
								+ "id integer primary key, "
								+ "textValue text, "
								+ "varcharValue varchar(255), "
								+ "charValue char(1))" ).executeUpdate() )
				) )
				.thenCompose( i -> factoryManager.stop() );
	}

	private Configuration constructConfiguration(String action, String strategy) {
		Configuration configuration = super.constructConfiguration();
		configuration.setProperty( Settings.HBM2DDL_AUTO, action );
		configuration.setProperty( HBM2DDL_JDBC_METADATA_EXTRACTOR_STRATEGY, strategy );
		return configuration;
	}

	@Entity(name = "CharacterTypes")
	@Table(name = CharacterTypes.TABLE_NAME)
	public static class CharacterTypes {
		public static final String TABLE_NAME = "CHARACTER_TYPES_TABLE";

		@Id
		Integer id;

		String textValue;

		String varcharValue;

		Character charValue;
	}
}
