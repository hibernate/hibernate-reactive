/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.Collection;
import java.util.List;

import org.hibernate.cfg.AvailableSettings;
import org.hibernate.cfg.Configuration;
import org.hibernate.reactive.StatementInspectorTest.Book;
import org.hibernate.reactive.StatementInspectorTest.DelegatingStatementInspector;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Like {@link StatementInspectorTest}, but with {@value AvailableSettings#STATEMENT_BATCH_SIZE}
 * in the configuration: the sessions batch the inserts from the start,
 * and the inspector sees each batched statement once.
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class StatementInspectorBatchingTest extends BaseReactiveTest {

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( Book.class );
	}

	@Override
	protected Configuration constructConfiguration() {
		Configuration configuration = super.constructConfiguration();
		configuration.setProperty( AvailableSettings.STATEMENT_INSPECTOR, DelegatingStatementInspector.class.getName() );
		configuration.setProperty( AvailableSettings.STATEMENT_BATCH_SIZE, "10" );
		return configuration;
	}

	@BeforeEach
	@AfterEach
	public void resetInspector() {
		DelegatingStatementInspector.reset();
	}

	@Test
	public void testBatchedInsertsInStatefulSession(VertxTestContext context) {
		Book first = new Book( 1, "Snow Crash" );
		Book second = new Book( 2, "Cryptonomicon" );
		Book third = new Book( 3, "Anathem" );

		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( first, second, third ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Book.class, first.getId(), third.getId() ) ) )
				.thenAccept( found -> {
					assertThat( found ).containsExactly( first, third );
					assertThat( DelegatingStatementInspector.inspectedSqls() )
							.filteredOn( sql -> sql.toLowerCase().startsWith( "insert " ) )
							.hasSize( 1 );
				} )
		);
	}

	@Test
	public void testBatchedInsertsInStatelessSession(VertxTestContext context) {
		Book first = new Book( 4, "The Diamond Age" );
		Book second = new Book( 5, "Seveneves" );

		test( context, getMutinySessionFactory()
				.withStatelessTransaction( s -> s.insertAll( first, second ) )
				.chain( () -> getMutinySessionFactory().withStatelessSession( s -> s.get( Book.class, second.getId() ) ) )
				.invoke( found -> {
					assertThat( found ).isEqualTo( second );
					assertThat( DelegatingStatementInspector.inspectedSqls() )
							.filteredOn( sql -> sql.toLowerCase().startsWith( "insert " ) )
							.hasSize( 1 );
				} )
		);
	}
}
