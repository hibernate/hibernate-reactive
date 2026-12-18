/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

import org.hibernate.HibernateException;
import org.hibernate.StatementObserver;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.cfg.Configuration;
import org.hibernate.reactive.testing.SqlStatementTracker;
import org.hibernate.resource.jdbc.spi.StatementInspector;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hibernate.reactive.testing.ReactiveAssertions.assertThrown;

/**
 * Tests that the {@link StatementObserver} of the session factory is notified of the SQL statements executed by
 * stateful and stateless reactive sessions.
 * <p>
 * A {@link StatementInspector} adds a comment to each statement, to check that
 * the observer sees the SQL after the inspection, like in Hibernate ORM.
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class StatementObserverTest extends BaseReactiveTest {

	private static final String INSPECTED_COMMENT = "/* inspected */ ";
	private static final int NOT_BATCHED = -1;

	private static SqlStatementTracker sqlTracker;

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( Book.class );
	}

	@Override
	protected Configuration constructConfiguration() {
		Configuration configuration = super.constructConfiguration();
		configuration.setProperty( AvailableSettings.STATEMENT_OBSERVER, FactoryStatementObserver.class.getName() );
		configuration.setProperty( AvailableSettings.STATEMENT_INSPECTOR, CommentingStatementInspector.class.getName() );
		sqlTracker = new SqlStatementTracker( sql -> true, configuration.getProperties() );
		return configuration;
	}

	@Override
	protected void addServices(StandardServiceRegistryBuilder builder) {
		sqlTracker.registerService( builder );
	}

	@BeforeEach
	@AfterEach
	public void reset() {
		FactoryStatementObserver.RECORDER.clear();
		FactoryStatementObserver.failure = null;
		if ( sqlTracker != null ) {
			sqlTracker.clear();
		}
	}

	@Test
	public void testStatefulSession(VertxTestContext context) {
		Book dune = new Book( 1, "Dune" );
		Book foundation = new Book( 2, "Foundation" );
		Book renamed = new Book( 2, "Second Foundation" );

		test( context, getMutinySessionFactory()
				.withTransaction( s -> s.persistAll( dune, foundation ) )
				.chain( () -> getMutinySessionFactory().withSession( s -> s.find( Book.class, dune.getId() ) ) )
				.invoke( found -> assertThat( found ).isEqualTo( dune ) )
				.chain( () -> getMutinySessionFactory().withTransaction( s -> s
						.createMutationQuery( "update StatementObserverBook set title = :title where id = :id" )
						.setParameter( "title", renamed.getTitle() )
						.setParameter( "id", renamed.getId() )
						.executeUpdate() ) )
				.invoke( updated -> assertThat( updated ).isEqualTo( 1 ) )
				.chain( () -> getMutinySessionFactory().withSession( s -> s
						.createNativeQuery( "select title from StatementObserverBook where id = 2", String.class )
						.getSingleResult() ) )
				.invoke( title -> {
					assertThat( title ).isEqualTo( renamed.getTitle() );
					assertThat( FactoryStatementObserver.RECORDER.sqls() )
							.isEqualTo( sqlTracker.getLoggedQueries() )
							.allSatisfy( sql -> assertThat( sql ).startsWith( INSPECTED_COMMENT ) )
							.filteredOn( sql -> sql.startsWith( INSPECTED_COMMENT + "insert " ) )
							.hasSize( 2 );
					assertThat( FactoryStatementObserver.RECORDER.batchPositions() )
							.isNotEmpty()
							.containsOnly( NOT_BATCHED );
				} )
		);
	}

	@Test
	public void testStatelessSession(VertxTestContext context) {
		Book book = new Book( 3, "Hyperion" );

		test( context, getMutinySessionFactory()
				.withStatelessTransaction( s -> s.insert( book ) )
				.chain( () -> getMutinySessionFactory().withStatelessSession( s -> s.get( Book.class, book.getId() ) ) )
				.invoke( found -> {
					assertThat( found ).isEqualTo( book );
					assertThat( FactoryStatementObserver.RECORDER.sqls() )
							.isEqualTo( sqlTracker.getLoggedQueries() )
							.allSatisfy( sql -> assertThat( sql ).startsWith( INSPECTED_COMMENT ) )
							.hasSize( 2 );
					assertThat( FactoryStatementObserver.RECORDER.batchPositions() )
							.containsExactly( NOT_BATCHED, NOT_BATCHED );
				} )
		);
	}

	// Like testStatelessSession, but the inserts are batched: the observer is notified once for each entity,
	// with its position in the batch, like Hibernate ORM does for each JDBC addBatch()
	@Test
	public void testStatelessSessionBatch(VertxTestContext context) {
		Book first = new Book( 4, "Endymion" );
		Book second = new Book( 5, "Ilium" );

		test( context, getMutinySessionFactory()
				.withStatelessTransaction( s -> s.insertAll( 2, (Object[]) new Book[] { first, second } ) )
				.invoke( () -> {
					List<Performed> inserts = FactoryStatementObserver.RECORDER.performed().stream()
							.filter( performed -> performed.sql().startsWith( INSPECTED_COMMENT + "insert " ) )
							.toList();
					assertThat( inserts ).extracting( Performed::batchPosition ).containsExactly( 1, 2 );
					assertThat( inserts ).extracting( Performed::sql ).containsOnly( inserts.get( 0 ).sql() );
					// The batch is sent to the database as a single statement
					assertThat( sqlTracker.getLoggedQueries() ).containsExactly( inserts.get( 0 ).sql() );
				} )
		);
	}

	@Test
	public void testObserverExceptionFailsOperation(VertxTestContext context) {
		FactoryStatementObserver.failure = new IllegalStateException( "Statement rejected by observer" );

		test( context, assertThrown( HibernateException.class, getMutinySessionFactory()
				.withSession( s -> s.find( Book.class, 999 ) ) )
				.invoke( e -> {
					assertThat( e )
							.hasCauseInstanceOf( IllegalStateException.class )
							.hasMessageContaining( "Statement rejected by observer" );
					assertThat( sqlTracker.getLoggedQueries() ).isEmpty();
				} )
		);
	}

	public record Performed(String sql, int batchPosition) {
	}

	public static class RecordingStatementObserver implements StatementObserver {
		private final List<Performed> performed = new CopyOnWriteArrayList<>();

		@Override
		public void performingSql(String sql, int batchPosition) {
			performed.add( new Performed( sql, batchPosition ) );
		}

		List<Performed> performed() {
			return List.copyOf( performed );
		}

		List<String> sqls() {
			return performed.stream().map( Performed::sql ).toList();
		}

		List<Integer> batchPositions() {
			return performed.stream().map( Performed::batchPosition ).toList();
		}

		void clear() {
			performed.clear();
		}
	}

	/**
	 * The observer of the session factory, created by Hibernate from the class name.
	 */
	public static class FactoryStatementObserver implements StatementObserver {
		static final RecordingStatementObserver RECORDER = new RecordingStatementObserver();
		static volatile RuntimeException failure;

		@Override
		public void performingSql(String sql, int batchPosition) {
			if ( failure != null ) {
				throw failure;
			}
			RECORDER.performingSql( sql, batchPosition );
		}
	}

	public static class CommentingStatementInspector implements StatementInspector {
		@Override
		public String inspect(String sql) {
			return INSPECTED_COMMENT + sql;
		}
	}

	@Entity(name = "StatementObserverBook")
	@Table(name = "StatementObserverBook")
	public static class Book {
		@Id
		private Integer id;
		private String title;

		public Book() {
		}

		public Book(Integer id, String title) {
			this.id = id;
			this.title = title;
		}

		public Integer getId() {
			return id;
		}

		public String getTitle() {
			return title;
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof Book other
					&& Objects.equals( title, other.title );
		}

		@Override
		public int hashCode() {
			return Objects.hashCode( title );
		}
	}
}
