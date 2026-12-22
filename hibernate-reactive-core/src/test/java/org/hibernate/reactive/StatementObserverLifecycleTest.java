/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

import org.hibernate.LockMode;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.cfg.Configuration;
import org.hibernate.reactive.mutiny.Mutiny;
import org.hibernate.reactive.testing.SqlStatementTracker;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import static jakarta.persistence.CascadeType.ALL;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Like {@link StatementObserverTest}, but with the statements of the life cycle of entities
 * with a generated identifier, a version and an association: the observer must be notified
 * of every statement that the sessions execute, and only of those.
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class StatementObserverLifecycleTest extends BaseReactiveTest {

	private static final int NOT_BATCHED = -1;

	private static SqlStatementTracker sqlTracker;

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( Author.class, Book.class );
	}

	@Override
	protected Configuration constructConfiguration() {
		Configuration configuration = super.constructConfiguration();
		configuration.setProperty( AvailableSettings.STATEMENT_OBSERVER, StatementObserverTest.FactoryStatementObserver.class.getName() );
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
		StatementObserverTest.FactoryStatementObserver.RECORDER.clear();
		StatementObserverTest.FactoryStatementObserver.failure = null;
		if ( sqlTracker != null ) {
			sqlTracker.clear();
		}
	}

	@Test
	public void testLifecycle(VertxTestContext context) {
		final Author author = new Author( "Frank Herbert" );
		final Book dune = new Book( "Dune", author );
		final Book messiah = new Book( "Dune Messiah", author );
		author.books.add( dune );
		author.books.add( messiah );
		final Mutiny.SessionFactory factory = getMutinySessionFactory();

		test( context, factory
				// Generated identifiers and cascade
				.withTransaction( s -> s.persist( author ) )
				// Lazy association, then an update of the version with dirty checking
				.chain( () -> factory.withTransaction( s -> s
						.find( Author.class, author.id )
						.call( found -> Mutiny.fetch( found.books ) )
						.invoke( found -> {
							assertThat( found.books ).containsExactlyInAnyOrder( dune, messiah );
							found.name = "Frank Patrick Herbert";
						} ) ) )
				// Merge of a detached entity, which loads it first
				.chain( () -> factory.withTransaction( s -> s
						.merge( new Author( author.id, "Frank Herbert", 1 ) ) ) )
				// Refresh and pessimistic lock
				.chain( () -> factory.withTransaction( s -> s
						.find( Author.class, author.id )
						.call( s::refresh )
						.call( found -> s.lock( found, LockMode.PESSIMISTIC_WRITE ) ) ) )
				// Delete of the entity and of its association, with the version
				.chain( () -> factory.withTransaction( s -> s
						.find( Author.class, author.id )
						.call( found -> Mutiny.fetch( found.books ) )
						.call( s::remove ) ) )
				.chain( () -> factory.withSession( s -> s.find( Author.class, author.id ) ) )
				.invoke( found -> {
					assertThat( found ).isNull();
					final List<String> observed = StatementObserverTest.FactoryStatementObserver.RECORDER.sqls();
					assertThat( observed )
							.isEqualTo( sqlTracker.getLoggedQueries() )
							.anySatisfy( sql -> assertThat( sql ).startsWith( "insert " ) )
							.anySatisfy( sql -> assertThat( sql ).startsWith( "update " ) )
							.anySatisfy( sql -> assertThat( sql ).startsWith( "delete " ) );
					assertThat( StatementObserverTest.FactoryStatementObserver.RECORDER.batchPositions() )
							.containsOnly( NOT_BATCHED );
				} )
		);
	}

	@Entity(name = "StatementObserverAuthor")
	@Table(name = "StatementObserverAuthor")
	public static class Author {
		@Id
		@GeneratedValue
		Long id;

		@Version
		Integer version;

		String name;

		@OneToMany(mappedBy = "author", cascade = ALL)
		List<Book> books = new ArrayList<>();

		public Author() {
		}

		public Author(String name) {
			this.name = name;
		}

		public Author(Long id, String name, Integer version) {
			this.id = id;
			this.name = name;
			this.version = version;
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof Author other
					&& Objects.equals( name, other.name );
		}

		@Override
		public int hashCode() {
			return Objects.hashCode( name );
		}
	}

	@Entity(name = "StatementObserverAuthorBook")
	@Table(name = "StatementObserverAuthorBook")
	public static class Book {
		@Id
		@GeneratedValue
		Long id;

		String title;

		@ManyToOne(fetch = FetchType.LAZY)
		Author author;

		public Book() {
		}

		public Book(String title, Author author) {
			this.title = title;
			this.author = author;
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
