/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.Collection;
import java.util.List;

import org.hibernate.cfg.AvailableSettings;
import org.hibernate.cfg.Configuration;
import org.hibernate.reactive.StatementObserverTest.Book;
import org.hibernate.reactive.StatementObserverTest.FactoryStatementObserver;
import org.hibernate.reactive.StatementObserverTest.Performed;
import org.hibernate.reactive.stage.Stage;
import org.hibernate.reactive.util.internal.CompletionStages;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Like {@link StatementObserverTest}, but with {@value AvailableSettings#STATEMENT_BATCH_SIZE}
 * in the configuration: the observer is notified once for each batched entity,
 * with its position in the batch starting from 1, like Hibernate ORM does for each JDBC addBatch().
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class StatementObserverBatchingTest extends BaseReactiveTest {

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( Book.class );
	}

	@Override
	protected Configuration constructConfiguration() {
		Configuration configuration = super.constructConfiguration();
		configuration.setProperty( AvailableSettings.STATEMENT_OBSERVER, FactoryStatementObserver.class.getName() );
		configuration.setProperty( AvailableSettings.STATEMENT_BATCH_SIZE, "10" );
		return configuration;
	}

	@BeforeEach
	@AfterEach
	public void resetObserver() {
		FactoryStatementObserver.RECORDER.clear();
	}

	@Test
	public void testBatchedInsertsInStatefulSession(VertxTestContext context) {
		Book first = new Book( 1, "Snow Crash" );
		Book second = new Book( 2, "Cryptonomicon" );
		Book third = new Book( 3, "Anathem" );

		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( first, second, third ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Book.class, first.getId() ) ) )
				.thenAccept( found -> {
					assertThat( found ).isEqualTo( first );
					assertThat( FactoryStatementObserver.RECORDER.performed() )
							.filteredOn( performed -> isInsert( performed.sql() ) )
							.extracting( Performed::batchPosition )
							.containsExactly( 1, 2, 3 );
					assertThat( FactoryStatementObserver.RECORDER.performed() )
							.filteredOn( performed -> isSelect( performed.sql() ) )
							.extracting( Performed::batchPosition )
							.containsExactly( -1 );
				} )
		);
	}

	// Each batch starts again from position 1
	@Test
	public void testDynamicBatchSize(VertxTestContext context) {
		Book first = new Book( 4, "The Diamond Age" );
		Book second = new Book( 5, "Seveneves" );
		Book third = new Book( 6, "Reamde" );
		Book fourth = new Book( 7, "Fall" );
		Book fifth = new Book( 8, "Termination Shock" );

		Stage.Session session = getSessionFactory().createSession();
		session.setBatchSize( 2 );
		test( context, session.withTransaction( tx -> session.persist( first, second, third, fourth, fifth ) )
				.thenAccept( v -> assertThat( FactoryStatementObserver.RECORDER.performed() )
						.filteredOn( performed -> isInsert( performed.sql() ) )
						.extracting( Performed::batchPosition )
						// Like in Hibernate ORM, the last batch, with a single entity, has the position 1,
						// even if it's executed as a statement that isn't batched
						.containsExactly( 1, 2, 1, 2, 1 ) )
				.handle( CompletionStages::handle )
				.thenCompose( handler -> session.close().thenCompose( v -> handler.getResultAsCompletionStage() ) )
		);
	}

	private static boolean isInsert(String sql) {
		return sql.toLowerCase().startsWith( "insert " );
	}

	private static boolean isSelect(String sql) {
		return sql.toLowerCase().startsWith( "select " );
	}
}
