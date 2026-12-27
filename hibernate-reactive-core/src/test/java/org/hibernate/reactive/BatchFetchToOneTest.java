/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

import org.hibernate.Hibernate;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.cfg.Configuration;
import org.hibernate.reactive.EagerManyToOneAssociationTest.Author;
import org.hibernate.reactive.EagerManyToOneAssociationTest.Book;
import org.hibernate.reactive.MergeInverseOneToOneTest.Child;
import org.hibernate.reactive.MergeInverseOneToOneTest.Parent;
import org.hibernate.reactive.testing.SqlStatementTracker;

import org.junit.jupiter.api.Test;

import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Embeddable;
import jakarta.persistence.Embedded;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.ManyToMany;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hibernate.cfg.AvailableSettings.DEFAULT_BATCH_FETCH_SIZE;

class BatchFetchToOneTest extends BaseReactiveTest {

	private static final SqlStatementTracker tracker = new SqlStatementTracker( sql -> sql.startsWith( "select" ) || sql.startsWith( "update" ) );

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( Library.class, Author.class, Book.class, Child.class, Parent.class );
	}

	@Override
	protected void setProperties(Configuration configuration) {
		super.setProperties( configuration );
		configuration.setProperty( DEFAULT_BATCH_FETCH_SIZE, "16" );
	}

	@Override
	protected void addServices(StandardServiceRegistryBuilder builder) {
		tracker.registerService( builder );
	}

	// The eager association must be loaded in one secondary select, even with repeated and null keys.
	@Test
	void eagerManyToOne(VertxTestContext context) {
		final Book first = new Book( 1, "Good Omens" );
		final Book second = new Book( 2, "Piranesi" );
		final var result = getSessionFactory()
				.withTransaction( session -> session.persist(
						first, second,
						new Author( 1, "Terry Pratchett", first ),
						new Author( 2, "Susanna Clarke", second ),
						new Author( 3, "Neil Gaiman", first ),
						new Author( 4, "Anonymous", null )
				) )
				.thenCompose( v -> getSessionFactory().withSession( session -> {
					tracker.clear();
					return session.createSelectionQuery( "from Author order by id", Author.class ).getResultList();
				} ) )
				.thenAccept( authors -> {
					assertThat( authors ).hasSize( 4 );
					assertThat( Hibernate.isInitialized( authors.get( 0 ).getBook() ) ).isTrue();
					assertThat( Hibernate.isInitialized( authors.get( 1 ).getBook() ) ).isTrue();
					assertThat( authors ).extracting( Author::getBook ).containsExactly( first, second, first, null );
					assertThat( authors.get( 2 ).getBook() ).isSameAs( authors.get( 0 ).getBook() );
					assertThat( tracker.getLoggedQueries() ).hasSize( 2 );
				} );
		test( context, result );
	}

	// The last book needs a second batch. Read-only owners have no snapshot to update.
	@Test
	void readOnlyAcrossBatches(VertxTestContext context) {
		final List<Book> books = new ArrayList<>();
		final List<Object> entities = new ArrayList<>();
		for ( int i = 1; i <= 17; i++ ) {
			final Book book = new Book( i, "Book " + i );
			books.add( book );
			entities.add( book );
			entities.add( new Author( i, "Author " + i, book ) );
		}
		final var result = getSessionFactory()
				.withTransaction( session -> session.persist( entities.toArray() ) )
				.thenCompose( v -> getSessionFactory().withSession( session -> {
					tracker.clear();
					return session.createSelectionQuery( "from Author order by id", Author.class )
							.setReadOnly( true )
							.getResultList();
				} ) )
				.thenAccept( authors -> {
					assertThat( authors ).extracting( Author::getBook ).containsExactlyElementsOf( books );
					assertThat( tracker.getLoggedQueries() ).hasSize( 3 );
				} );
		test( context, result );
	}

	record AuthorView(Author author) {}

	// A constructor expression needs the association proxy before the batch is loaded.
	@Test
	void constructorExpression(VertxTestContext context) {
		final Book first = new Book( 1, "Beloved" );
		final Book second = new Book( 2, "Middlemarch" );
		final var result = getSessionFactory()
				.withTransaction( session -> session.persist(
						first, second, new Author( 1, "Toni Morrison", first ), new Author( 2, "George Eliot", second )
				) )
				.thenCompose( v -> getSessionFactory().withSession( session -> {
					tracker.clear();
					return session.createSelectionQuery(
							"select new " + AuthorView.class.getName() + "(a) from Author a order by a.id", AuthorView.class
					).getResultList();
				} ) )
				.thenAccept( views -> {
					assertThat( views ).hasSize( 2 );
					assertThat( views ).allSatisfy( view -> assertThat( Hibernate.isInitialized( view.author().getBook() ) ).isTrue() );
					assertThat( views ).extracting( view -> view.author().getBook().getTitle() )
							.containsExactly( first.getTitle(), second.getTitle() );
					assertThat( tracker.getLoggedQueries() ).hasSize( 2 );
				} );
		test( context, result );
	}

	// Both sides of the association resolve to the same instances, from find() and from queries on either side.
	@Test
	void bidirectionalOneToOne(VertxTestContext context) {
		final Parent parent = new Parent( 1L, "parent" );
		final Child child = new Child( 2L, "child", parent );
		parent.child = child;
		final var result = getSessionFactory()
				.withTransaction( session -> session.persist( parent, child ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Parent.class, parent.id ) ) )
				.thenAccept( found -> assertThat( found.child.parent ).isSameAs( found ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s
						.createSelectionQuery( "from Parent", Parent.class ).getSingleResult() ) )
				.thenAccept( found -> assertThat( found.child.parent ).isSameAs( found ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s
						.createSelectionQuery( "from Child", Child.class ).getSingleResult() ) )
				.thenAccept( found -> assertThat( found.parent.child ).isSameAs( found ) );
		test( context, result );
	}

	// The eager association is filled after assembly, while the other association must stay lazy.
	@Test
	void embeddedAssociation(VertxTestContext context) {
		final Book book = new Book( 1, "Frankenstein" );
		final Author author = new Author( 1, "Mary Shelley", book );
		final Library library = new Library();
		library.id = 1;
		library.name = "Central";
		library.selection = new Selection();
		library.selection.book = book;
		library.selection.author = author;
		library.books.add( book );
		library.tags.add( "fiction" );

		final var result = getSessionFactory()
				.withTransaction( s -> s.persist( book, author, library ) )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.createSelectionQuery( "from Library", Library.class ).getSingleResult()
						.thenCompose( found -> {
							assertThat( found.selection.book ).isEqualTo( book );
							assertThat( Hibernate.isInitialized( found.selection.author ) ).isFalse();
							tracker.clear();
							return s.fetch( found.books )
									.thenAccept( books -> assertThat( books ).containsExactly( book ) )
									.thenCompose( unused -> s.fetch( found.tags ) )
									.thenAccept( tags -> assertThat( tags ).containsExactly( "fiction" ) );
						} ) ) )
				.thenRun( () -> assertThat( tracker.getLoggedQueries() ).noneMatch( sql -> sql.startsWith( "update" ) ) );
		test( context, result );
	}

	@Embeddable
	static class Selection {
		@ManyToOne
		Book book;
		@ManyToOne(fetch = FetchType.LAZY)
		Author author;
	}

	@Entity(name = "Library")
	@Table(name = "Libraries")
	static class Library {
		@Id
		int id;
		String name;
		@Embedded
		Selection selection;
		@ManyToMany
		List<Book> books = new ArrayList<>();
		@ElementCollection
		List<String> tags = new ArrayList<>();

		@Override
		public boolean equals(Object other) {
			return other instanceof Library library && Objects.equals( name, library.name );
		}

		@Override
		public int hashCode() {
			return Objects.hashCode( name );
		}
	}
}
