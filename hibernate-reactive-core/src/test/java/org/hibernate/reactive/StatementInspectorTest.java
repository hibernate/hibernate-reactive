/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.UnaryOperator;

import org.hibernate.HibernateException;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.cfg.Configuration;
import org.hibernate.reactive.stage.Stage;
import org.hibernate.reactive.testing.SqlStatementTracker;
import org.hibernate.reactive.util.internal.CompletionStages;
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
 * Tests that a configured {@link StatementInspector} inspects and can rewrite
 * SQL statements executed by stateful and stateless reactive sessions.
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class StatementInspectorTest extends BaseReactiveTest {

	private static final String INSPECTED_COMMENT = "/* inspected */ ";

	private static SqlStatementTracker sqlTracker;

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( Book.class );
	}

	@Override
	protected Configuration constructConfiguration() {
		Configuration configuration = super.constructConfiguration();
		configuration.setProperty(
				AvailableSettings.STATEMENT_INSPECTOR,
				DelegatingStatementInspector.class.getName()
		);
		sqlTracker = new SqlStatementTracker( sql -> true, configuration.getProperties() );
		return configuration;
	}

	@Override
	protected void addServices(StandardServiceRegistryBuilder builder) {
		sqlTracker.registerService( builder );
	}

	@BeforeEach
	@AfterEach
	public void resetInspector() {
		DelegatingStatementInspector.reset();
		if ( sqlTracker != null ) {
			sqlTracker.clear();
		}
	}

	@Test
	public void testStatefulSessionInspectAndRewrite(VertxTestContext context) {
		Book dune = new Book( 1, "Dune" );
		Book foundation = new Book( 2, "Foundation" );
		Book updatedDune = new Book( 1, "Dune Messiah" );
		DelegatingStatementInspector.setRewriter( sql -> INSPECTED_COMMENT + sql.replace( "'PLACEHOLDER'", "'Dune'" ) );

		test( context, getMutinySessionFactory()
				.withTransaction( s -> s.persistAll( dune, foundation ) )
				.chain( () -> getMutinySessionFactory().withSession( s -> s.find( Book.class, dune.getId() ) ) )
				.invoke( found -> assertThat( found ).isEqualTo( dune ) )
				.chain( () -> getMutinySessionFactory().withSession( s -> s
						.createSelectionQuery( "from StatementInspectorBook where id = :id", Book.class )
						.setParameter( "id", foundation.getId() )
						.getSingleResult() ) )
				.invoke( found -> assertThat( found ).isEqualTo( foundation ) )
				.chain( () -> getMutinySessionFactory().withSession( s -> s
						.createNativeQuery( "select title from StatementInspectorBook where title = 'PLACEHOLDER'", String.class )
						.getSingleResult() ) )
				.invoke( title -> assertThat( title ).isEqualTo( dune.getTitle() ) )
				.chain( () -> getMutinySessionFactory().withTransaction( s -> s.merge( updatedDune ) ) )
				.chain( () -> getMutinySessionFactory().withSession( s -> s.find( Book.class, updatedDune.getId() ) ) )
				.invoke( found -> assertThat( found ).isEqualTo( updatedDune ) )
				.chain( () -> getMutinySessionFactory().withTransaction( s -> s
						.find( Book.class, foundation.getId() )
						.chain( s::remove ) ) )
				.invoke( () -> {
					assertThat( DelegatingStatementInspector.inspectedSqls() ).isNotEmpty();
					assertThat( sqlTracker.getLoggedQueries() )
							.isNotEmpty()
							.allSatisfy( logged -> assertThat( logged ).startsWith( INSPECTED_COMMENT ) );
				} )
		);
	}

	@Test
	public void testStatelessSessionInspectAndRewrite(VertxTestContext context) {
		Book book = new Book( 3, "Hyperion" );
		Book batchBook1 = new Book( 4, "Endymion" );
		Book batchBook2 = new Book( 5, "Ilium" );
		DelegatingStatementInspector.setRewriter( sql -> INSPECTED_COMMENT + sql.replace( "'PLACEHOLDER'", "'Hyperion'" ) );

		test( context, getMutinySessionFactory()
				.withStatelessTransaction( s -> s.insert( book )
						.chain( () -> s.insertAll( 2, (Object[]) new Book[] { batchBook1, batchBook2 } ) ) )
				.chain( () -> getMutinySessionFactory().withStatelessSession( s -> s.get( Book.class, book.getId() ) ) )
				.invoke( found -> assertThat( found ).isEqualTo( book ) )
				.chain( () -> getMutinySessionFactory().withStatelessSession( s -> s
						.createNativeQuery( "select title from StatementInspectorBook where title = 'PLACEHOLDER'", String.class )
						.getSingleResult() ) )
				.invoke( title -> {
					assertThat( title ).isEqualTo( book.getTitle() );
					assertThat( DelegatingStatementInspector.inspectedSqls() ).isNotEmpty();
					assertThat( sqlTracker.getLoggedQueries() )
							.isNotEmpty()
							.allSatisfy( logged -> assertThat( logged ).startsWith( INSPECTED_COMMENT ) );
				} )
		);
	}

	@Test
	public void testNullReturnKeepsOriginalSql(VertxTestContext context) {
		Book book = new Book( 6, "Neuromancer" );
		DelegatingStatementInspector.setRewriter( sql -> null );

		test( context, getMutinySessionFactory()
				.withTransaction( s -> s.persist( book ) )
				.chain( () -> getMutinySessionFactory().withSession( s -> s.find( Book.class, book.getId() ) ) )
				.invoke( found -> {
					assertThat( found ).isEqualTo( book );
					assertThat( DelegatingStatementInspector.inspectedSqls() ).isNotEmpty();
				} )
		);
	}

	@Test
	public void testInspectorExceptionFailsOperationAsynchronously(VertxTestContext context) {
		DelegatingStatementInspector.setRewriter( sql -> {
			throw new IllegalStateException( "Statement rejected by inspector" );
		} );

		test( context, assertThrown(
				HibernateException.class,
				getMutinySessionFactory().withSession( s -> s.find( Book.class, 999 ) )
		).invoke( e -> assertThat( e )
				.hasCauseInstanceOf( IllegalStateException.class )
				.hasMessageContaining( "Statement rejected by inspector" ) ) );
	}

	@Test
	public void testProxyConnectionAndDynamicBatchSize(VertxTestContext context) {
		Book book1 = new Book( 7, "Solaris" );
		Book book2 = new Book( 8, "Fiasco" );
		Book book3 = new Book( 9, "Eden" );
		DelegatingStatementInspector.setRewriter( sql -> INSPECTED_COMMENT + sql );

		Stage.Session session = getSessionFactory().createSession();
		session.setBatchSize( 2 );
		test( context, session.withTransaction( tx -> session.persist( book1, book2 )
						.thenCompose( v -> session.flush() )
						.thenAccept( v -> session.setBatchSize( 1 ) )
						.thenCompose( v -> session.persist( book3 ) ) )
				.thenRun( session::clear )
				.thenCompose( v -> session.find( Book.class, book1.getId() ) )
				.thenAccept( found -> assertThat( found ).isEqualTo( book1 ) )
				.thenCompose( v -> session.find( Book.class, book3.getId() ) )
				.thenAccept( found -> {
					assertThat( found ).isEqualTo( book3 );
					long insertCalls = DelegatingStatementInspector.inspectedSqls().stream()
							.filter( sql -> sql.toLowerCase().startsWith( "insert " ) )
							.count();
					long selectCalls = DelegatingStatementInspector.inspectedSqls().stream()
							.filter( sql -> sql.toLowerCase().startsWith( "select " ) )
							.count();
					// book1 + book2 batched into one insert, book3 inserted unbatched; both finds hit DB after clear()
					assertThat( insertCalls ).isEqualTo( 2 );
					assertThat( selectCalls ).isEqualTo( 2 );
					assertThat( sqlTracker.getLoggedQueries() )
							.isNotEmpty()
							.allSatisfy( logged -> assertThat( logged ).startsWith( INSPECTED_COMMENT ) );
				} )
				.handle( CompletionStages::handle )
				.thenCompose( handler -> session.close().thenCompose( v -> handler.getResultAsCompletionStage() ) )
		);
	}

	// Like testStatefulSessionInspectAndRewrite, but with a mutation query and the Stage API
	@Test
	public void testMutationQueryWithStages(VertxTestContext context) {
		Book book = new Book( 10, "Ubik" );
		Book renamed = new Book( 10, "Valis" );
		DelegatingStatementInspector.setRewriter( sql -> INSPECTED_COMMENT + sql );

		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( book ) )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.createMutationQuery( "update StatementInspectorBook set title = :title where id = :id" )
						.setParameter( "title", renamed.getTitle() )
						.setParameter( "id", renamed.getId() )
						.executeUpdate() ) )
				.thenAccept( updated -> assertThat( updated ).isEqualTo( 1 ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Book.class, renamed.getId() ) ) )
				.thenAccept( found -> {
					assertThat( found ).isEqualTo( renamed );
					assertThat( DelegatingStatementInspector.inspectedSqls() )
							.anySatisfy( sql -> assertThat( sql ).startsWithIgnoringCase( "update " ) );
					assertThat( sqlTracker.getLoggedQueries() )
							.isNotEmpty()
							.allSatisfy( logged -> assertThat( logged ).startsWith( INSPECTED_COMMENT ) );
				} )
		);
	}

	public static class DelegatingStatementInspector implements StatementInspector {
		private static final List<String> inspectedSqls = new CopyOnWriteArrayList<>();
		private static volatile UnaryOperator<String> rewriter = UnaryOperator.identity();

		static void setRewriter(UnaryOperator<String> rewriter) {
			DelegatingStatementInspector.rewriter = rewriter;
		}

		static void reset() {
			inspectedSqls.clear();
			rewriter = UnaryOperator.identity();
		}

		static List<String> inspectedSqls() {
			return List.copyOf( inspectedSqls );
		}

		@Override
		public String inspect(String sql) {
			inspectedSqls.add( sql );
			return rewriter.apply( sql );
		}
	}

	@Entity(name = "StatementInspectorBook")
	@Table(name = "StatementInspectorBook")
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
