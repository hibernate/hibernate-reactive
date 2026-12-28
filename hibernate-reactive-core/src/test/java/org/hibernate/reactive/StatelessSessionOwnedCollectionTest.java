/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.ManyToMany;
import jakarta.persistence.Table;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The update and the upsert of an entity with a stateless session replace the rows of the collections it owns:
 * they used to fail with a {@link ClassCastException}.
 *
 * @see CollectionStatelessSessionListenerTest for the insert and the delete
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class StatelessSessionOwnedCollectionTest extends BaseReactiveTest {

	private final Author ann = new Author( 1L, "Ann" );
	private final Author bob = new Author( 2L, "Bob" );

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( Article.class, Author.class );
	}

	@BeforeEach
	public void populateDb(VertxTestContext context) {
		test( context, getSessionFactory().withTransaction( s -> s
				.persist( ann, bob, new Article( 1L, "Title", Set.of( "java", "sql" ), Set.of( ann ) ) ) ) );
	}

	@Test
	public void update(VertxTestContext context) {
		final Article changed = new Article( 1L, "Changed", Set.of( "sql", "vertx" ), Set.of( bob ) );
		test( context, getSessionFactory()
				.withStatelessTransaction( s -> s.update( changed ) )
				.thenCompose( v -> assertStored( 1L, changed ) )
		);
	}

	@Test
	public void updateMultiple(VertxTestContext context) {
		final Article other = new Article( 2L, "Other", Set.of( "java" ), Set.of( bob ) );
		final Article changed = new Article( 1L, "Changed", Set.of( "vertx" ), Set.of( ann, bob ) );
		final Article changedOther = new Article( 2L, "Changed", Set.of(), Set.of() );
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( other ) )
				.thenCompose( v -> getSessionFactory()
						.withStatelessTransaction( s -> s.updateMultiple( List.of( changed, changedOther ) ) ) )
				.thenCompose( v -> assertStored( 1L, changed ) )
				.thenCompose( v -> assertStored( 2L, changedOther ) )
		);
	}

	@Test
	public void upsert(VertxTestContext context) {
		final Article changed = new Article( 1L, "Changed", Set.of( "sql", "vertx" ), Set.of( bob ) );
		final Article added = new Article( 2L, "Added", Set.of( "java" ), Set.of( ann ) );
		test( context, getSessionFactory()
				.withStatelessTransaction( s -> s.upsert( changed ).thenCompose( v -> s.upsert( added ) ) )
				.thenCompose( v -> assertStored( 1L, changed ) )
				.thenCompose( v -> assertStored( 2L, added ) )
		);
	}

	private static CompletionStage<Void> assertStored(Long id, Article expected) {
		return getSessionFactory()
				.withSession( s -> s.find( Article.class, id ) )
				.thenAccept( found -> assertThat( found ).isEqualTo( expected ) );
	}

	@Entity(name = "Article")
	@Table(name = "SSOC_Article")
	public static class Article {
		@Id
		Long id;

		String title;

		@ElementCollection(fetch = FetchType.EAGER)
		Set<String> tags = new HashSet<>();

		@ManyToMany(fetch = FetchType.EAGER)
		Set<Author> authors = new HashSet<>();

		public Article() {
		}

		public Article(Long id, String title, Set<String> tags, Set<Author> authors) {
			this.id = id;
			this.title = title;
			this.tags.addAll( tags );
			this.authors.addAll( authors );
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof Article other
					&& Objects.equals( title, other.title )
					&& Set.copyOf( tags ).equals( Set.copyOf( other.tags ) )
					&& Set.copyOf( authors ).equals( Set.copyOf( other.authors ) );
		}

		@Override
		public int hashCode() {
			return Objects.hash( title );
		}

		@Override
		public String toString() {
			return id + ":" + title + ":" + tags + ":" + authors;
		}
	}

	@Entity(name = "Author")
	@Table(name = "SSOC_Author")
	public static class Author {
		@Id
		Long id;

		String name;

		public Author() {
		}

		public Author(Long id, String name) {
			this.id = id;
			this.name = name;
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof Author other && Objects.equals( name, other.name );
		}

		@Override
		public int hashCode() {
			return Objects.hash( name );
		}

		@Override
		public String toString() {
			return name;
		}
	}
}
