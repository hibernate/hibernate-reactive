/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionStage;

import org.hibernate.PropertyValueException;
import org.hibernate.StaleObjectStateException;
import org.hibernate.annotations.TenantId;
import org.hibernate.binder.internal.TenantIdBinder;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.cfg.Configuration;
import org.hibernate.context.spi.CurrentTenantIdentifierResolver;
import org.hibernate.reactive.stage.Stage;
import org.hibernate.reactive.testing.SqlStatementTracker;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Embeddable;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityNotFoundException;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.Inheritance;
import jakarta.persistence.InheritanceType;
import jakarta.persistence.OptimisticLockException;
import jakarta.persistence.SecondaryTable;
import jakarta.persistence.Table;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hibernate.cfg.MultiTenancySettings.MULTI_TENANT_IDENTIFIER_RESOLVER;
import static org.hibernate.cfg.MultiTenancySettings.MULTI_TENANT_RLS_ENABLED;
import static org.hibernate.reactive.testing.ReactiveAssertions.assertThrown;

/**
 * The secondary tables and the collection tables don't have the {@link TenantId} column: before changing them,
 * Hibernate checks that the stored row of the entity belongs to the tenant of the session.
 * <p>
 * The tests with the row of another tenant catch the error inside the transaction and commit it,
 * so that the rollback doesn't hide the changes to the other tables.
 *
 * @see TenantIdTest
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class TenantIdStoredRowTest extends BaseReactiveTest {

	private static final String ROOT = "root";
	private static final String MINE = "mine";
	private static final String YOURS = "yours";

	private static SqlStatementTracker sqlTracker;

	private Document document;
	private Album album;
	private Page page;
	private Movie movie;

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( Document.class, Album.class, Page.class, Media.class, Movie.class );
	}

	@Override
	protected Configuration constructConfiguration() {
		final Configuration configuration = super.constructConfiguration();
		configuration.getProperties().put( MULTI_TENANT_IDENTIFIER_RESOLVER, new RootTenantResolver() );
		configuration.setProperty( MULTI_TENANT_RLS_ENABLED, false );
		sqlTracker = new SqlStatementTracker( sql -> true, configuration.getProperties() );
		return configuration;
	}

	@Override
	protected void addServices(StandardServiceRegistryBuilder builder) {
		sqlTracker.registerService( builder );
	}

	@BeforeEach
	public void populateDb(VertxTestContext context) {
		document = new Document( 1L, MINE, "Title", "Text" );
		album = new Album( 2L, MINE, "Rock", "Jazz" );
		page = new Page( new PageId( 4L, 5 ), MINE, "Text" );
		movie = new Movie( 6L, MINE, "Title", "Director" );
		test( context, getSessionFactory()
				.withTransaction( MINE, (s, t) -> s.persist( document, album, page, movie ) )
				.thenAccept( v -> sqlTracker.clear() )
		);
	}

	@Test
	public void statelessUpdateSecondaryTableOfOtherTenant(VertxTestContext context) {
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> assertStale( s.update( new Document( 1L, YOURS, null, "Changed" ) ) ) )
				.thenAccept( v -> assertOnlyOwnershipCheck() )
				.thenCompose( v -> assertStored( Document.class, 1L, document ) )
		);
	}

	@Test
	public void statelessDeleteSecondaryTableOfOtherTenant(VertxTestContext context) {
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> assertStale( s.delete( new Document( 1L, YOURS, "Title", "Text" ) ) ) )
				.thenAccept( v -> assertOnlyOwnershipCheck() )
				.thenCompose( v -> assertStored( Document.class, 1L, document ) )
		);
	}

	@Test
	public void statelessUpdateCollectionOfOtherTenant(VertxTestContext context) {
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> assertStale( s.update( new Album( 2L, YOURS, "Changed" ) ) ) )
				.thenAccept( v -> assertOnlyOwnershipCheck() )
				.thenCompose( v -> assertStored( Album.class, 2L, album ) )
		);
	}

	@Test
	public void statelessDeleteCollectionOfOtherTenant(VertxTestContext context) {
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> assertStale( s.delete( new Album( 2L, YOURS, "Rock", "Jazz" ) ) ) )
				.thenAccept( v -> assertOnlyOwnershipCheck() )
				.thenCompose( v -> assertStored( Album.class, 2L, album ) )
		);
	}

	@Test
	public void statelessUpdateAllWithRowOfOtherTenant(VertxTestContext context) {
		final Album yours = new Album( 3L, YOURS, "Pop" );
		final Album changed = new Album( 3L, YOURS, "Changed" );
		test( context, getSessionFactory()
				.withTransaction( YOURS, (s, t) -> s.persist( yours ) )
				// The update of an album only changes the collection table: nothing else can detect the other tenant.
				// The check of the second entity executes the pending batch with the changes to the first one.
				.thenCompose( v -> getSessionFactory().withStatelessTransaction( YOURS, (s, t) -> assertStale(
						s.updateMultiple( List.of( changed, new Album( 2L, YOURS, "Changed" ) ) )
				) ) )
				.thenCompose( v -> assertStored( Album.class, 2L, album ) )
				.thenCompose( v -> assertStored( Album.class, 3L, changed ) )
		);
	}

	@Test
	public void statelessUpsertSecondaryTableOfOtherTenant(VertxTestContext context) {
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> assertStale( s.upsert( new Document( 1L, YOURS, "Changed", "Changed" ) ) ) )
				.thenAccept( v -> assertOnlyUpsertChecks() )
				.thenCompose( v -> assertStored( Document.class, 1L, document ) )
		);
	}

	@Test
	public void statelessUpsertCollectionOfOtherTenant(VertxTestContext context) {
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> assertStale( s.upsert( new Album( 2L, YOURS, "Changed" ) ) ) )
				.thenAccept( v -> assertOnlyUpsertChecks() )
				.thenCompose( v -> assertStored( Album.class, 2L, album ) )
		);
	}

	@Test
	public void statelessUpsertJoinedSubclassOfOtherTenant(VertxTestContext context) {
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> assertStale( s.upsert( new Movie( 6L, YOURS, "Changed", "Changed" ) ) ) )
				.thenAccept( v -> assertOnlyUpsertChecks() )
				.thenCompose( v -> assertStored( Movie.class, 6L, movie ) )
		);
	}

	@Test
	public void statelessUpsertWithCompositeId(VertxTestContext context) {
		final Page changed = new Page( page.id, MINE, "Changed" );
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> assertStale( s.upsert( new Page( page.id, YOURS, "Changed" ) ) ) )
				.thenAccept( v -> assertOnlyUpsertChecks() )
				.thenCompose( v -> assertStored( Page.class, page.id, page ) )
				.thenCompose( v -> getSessionFactory().withStatelessTransaction( MINE, (s, t) -> s.upsert( changed ) ) )
				.thenCompose( v -> assertStored( Page.class, page.id, changed ) )
		);
	}

	@Test
	public void statelessUpsertWithoutTransaction(VertxTestContext context) {
		test( context, getSessionFactory()
				.withStatelessSession( YOURS, s -> assertStale( s.upsert( new Album( 2L, YOURS, "Changed" ) ) ) )
				.thenAccept( v -> assertOnlyUpsertChecks() )
				.thenCompose( v -> assertStored( Album.class, 2L, album ) )
		);
	}

	@Test
	public void statelessUpsertMultipleWithRowOfOtherTenant(VertxTestContext context) {
		final Album added = new Album( 3L, YOURS, "Pop" );
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> assertStale(
						s.upsertMultiple( List.of( added, new Album( 2L, YOURS, "Changed" ) ) )
				) )
				.thenCompose( v -> assertStored( Album.class, 2L, album ) )
				.thenCompose( v -> assertStored( Album.class, 3L, added ) )
		);
	}

	@Test
	public void statelessUpsertOfSameTenant(VertxTestContext context) {
		final Document changedDocument = new Document( 1L, MINE, "Changed", "Changed" );
		final Album changedAlbum = new Album( 2L, MINE, "Changed" );
		final Movie changedMovie = new Movie( 6L, MINE, "Changed", "Changed" );
		test( context, getSessionFactory()
				.withStatelessTransaction( MINE, (s, t) -> s
						.upsertMultiple( List.of( changedDocument, changedAlbum, changedMovie ) ) )
				// The row belongs to the tenant: it's not necessary to check if it exists
				.thenAccept( v -> assertThat( selects() ).hasSize( 3 ) )
				.thenCompose( v -> assertStored( Document.class, 1L, changedDocument ) )
				.thenCompose( v -> assertStored( Album.class, 2L, changedAlbum ) )
				.thenCompose( v -> assertStored( Movie.class, 6L, changedMovie ) )
		);
	}

	@Test
	public void statelessUpsertOfMissingRow(VertxTestContext context) {
		// Without the tenant id: the session sets it
		final Document addedDocument = new Document( 11L, null, "Title", "Text" );
		final Album addedAlbum = new Album( 12L, null, "Pop" );
		final Movie addedMovie = new Movie( 16L, null, "Title", "Director" );
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> s
						.upsertMultiple( List.of( addedDocument, addedAlbum, addedMovie ) ) )
				.thenAccept( v -> {
					assertThat( selects() ).hasSize( 6 );
					assertThat( List.of( addedDocument.tenantId, addedAlbum.tenantId, addedMovie.tenantId ) )
							.containsOnly( YOURS );
				} )
				.thenCompose( v -> getSessionFactory().withSession( YOURS, s -> s
						.find( Document.class, 11L )
						.thenAccept( found -> assertThat( found ).isEqualTo( addedDocument ) )
						.thenCompose( vv -> s.find( Album.class, 12L ) )
						.thenAccept( found -> assertThat( found ).isEqualTo( addedAlbum ) )
						.thenCompose( vv -> s.find( Movie.class, 16L ) )
						.thenAccept( found -> assertThat( found ).isEqualTo( addedMovie ) ) ) )
		);
	}

	@Test
	public void statelessUpsertWithOtherTenantId(VertxTestContext context) {
		test( context, assertThrown(
				PropertyValueException.class,
				getSessionFactory().withStatelessTransaction( YOURS, (s, t) -> s.upsert( new Album( 12L, MINE, "Pop" ) ) )
		)
				.thenAccept( v -> assertThat( sqlTracker.getLoggedQueries() ).isEmpty() )
				.thenCompose( v -> assertStored( Album.class, 12L, null ) )
		);
	}

	@Test
	public void statelessUpsertOfRootTenant(VertxTestContext context) {
		final Album changed = new Album( 2L, MINE, "Changed" );
		test( context, getSessionFactory()
				.withStatelessTransaction( s -> s.upsert( changed ) )
				// The root tenant can change the rows of every tenant
				.thenAccept( v -> assertThat( selects() ).isEmpty() )
				.thenCompose( v -> assertStored( Album.class, 2L, changed ) )
		);
	}

	@Test
	public void statelessOperationsOfSameTenant(VertxTestContext context) {
		final Document changedDocument = new Document( 1L, MINE, "Changed", "Changed" );
		final Album changedAlbum = new Album( 2L, MINE, "Changed" );
		test( context, getSessionFactory()
				.withStatelessTransaction( MINE, (s, t) -> s.update( changedDocument )
						.thenCompose( v -> s.update( changedAlbum ) ) )
				.thenAccept( v -> assertThat( selects() ).hasSize( 2 ) )
				.thenCompose( v -> assertStored( Document.class, 1L, changedDocument ) )
				.thenCompose( v -> assertStored( Album.class, 2L, changedAlbum ) )
				.thenAccept( v -> sqlTracker.clear() )
				.thenCompose( v -> getSessionFactory().withStatelessTransaction( MINE, (s, t) -> s
						.delete( changedDocument )
						.thenCompose( vv -> s.delete( changedAlbum ) ) ) )
				.thenAccept( v -> assertThat( selects() ).hasSize( 2 ) )
				.thenCompose( v -> assertStored( Document.class, 1L, null ) )
				.thenCompose( v -> assertStored( Album.class, 2L, null ) )
		);
	}

	@Test
	public void statelessUpdateWithCompositeId(VertxTestContext context) {
		final Page changed = new Page( page.id, MINE, "Changed" );
		test( context, getSessionFactory()
				.withStatelessTransaction( YOURS, (s, t) -> assertStale( s.update( new Page( page.id, YOURS, "Changed" ) ) ) )
				.thenAccept( v -> assertOnlyOwnershipCheck() )
				.thenCompose( v -> assertStored( Page.class, page.id, page ) )
				.thenCompose( v -> getSessionFactory().withStatelessTransaction( MINE, (s, t) -> s.update( changed ) ) )
				.thenCompose( v -> assertStored( Page.class, page.id, changed ) )
		);
	}

	@Test
	public void statelessUpdateWithoutTransaction(VertxTestContext context) {
		final Page changed = new Page( page.id, MINE, "Changed" );
		test( context, getSessionFactory()
				.withStatelessSession( YOURS, s -> assertStale( s.update( new Page( page.id, YOURS, "Changed" ) ) ) )
				.thenCompose( v -> assertStored( Page.class, page.id, page ) )
				.thenCompose( v -> getSessionFactory().withStatelessSession( MINE, s -> s.update( changed ) ) )
				.thenCompose( v -> assertStored( Page.class, page.id, changed ) )
		);
	}

	@Test
	public void statelessOperationsOfRootTenant(VertxTestContext context) {
		final Document changed = new Document( 1L, MINE, "Changed", "Changed" );
		test( context, getSessionFactory()
				.withStatelessTransaction( s -> s.get( Document.class, 1L )
						.thenCompose( found -> {
							sqlTracker.clear();
							found.title = changed.title;
							found.text = changed.text;
							return s.update( found );
						} ) )
				// The root tenant can change the rows of every tenant
				.thenAccept( v -> assertThat( selects() ).isEmpty() )
				.thenCompose( v -> assertStored( Document.class, 1L, changed ) )
		);
	}

	@Test
	public void managedUpdateSecondaryTableOfOtherTenant(VertxTestContext context) {
		test( context, getSessionFactory()
				.withTransaction( YOURS, (s, t) -> findWithoutFilter( s, Document.class, 1L )
						.thenCompose( found -> {
							found.text = "Changed";
							return assertThrown( OptimisticLockException.class, s.flush() );
						} )
						.thenAccept( v -> {
							assertOnlyOwnershipCheck();
							// Don't try again when the transaction commits
							s.clear();
						} ) )
				.thenCompose( v -> assertStored( Document.class, 1L, document ) )
		);
	}

	@Test
	public void managedUpdateOfSameTenant(VertxTestContext context) {
		final Document changed = new Document( 1L, MINE, "Title", "Changed" );
		test( context, getSessionFactory()
				.withTransaction( MINE, (s, t) -> s.find( Document.class, 1L )
						.thenAccept( found -> {
							sqlTracker.clear();
							found.text = "Changed";
						} ) )
				.thenAccept( v -> assertThat( selects() ).hasSize( 1 ) )
				.thenCompose( v -> assertStored( Document.class, 1L, changed ) )
		);
	}

	@Test
	public void managedUpdateOfTableWithTenantColumn(VertxTestContext context) {
		final Document changed = new Document( 1L, MINE, "Changed", "Changed" );
		test( context, getSessionFactory()
				.withTransaction( MINE, (s, t) -> s.find( Document.class, 1L )
						.thenAccept( found -> {
							sqlTracker.clear();
							found.title = "Changed";
							found.text = "Changed";
						} ) )
				// The update of the first table is restricted to the tenant: it's not necessary to check the row
				.thenAccept( v -> assertThat( selects() ).isEmpty() )
				.thenCompose( v -> assertStored( Document.class, 1L, changed ) )
		);
	}

	@Test
	public void managedUpdateAfterPendingInsert(VertxTestContext context) {
		final Document added = new Document( 3L, MINE, "Title", null );
		test( context, getSessionFactory()
				.withTransaction( MINE, (s, t) -> {
					s.setBatchSize( 10 );
					return s.persist( added ).thenAccept( v -> added.text = "Text" );
				} )
				// The check finds the row only after the execution of the batch with the insert
				.thenAccept( v -> assertThat( selects() ).hasSize( 1 ) )
				.thenCompose( v -> assertStored( Document.class, 3L, added ) )
		);
	}

	@Test
	public void removeReferenceOfOtherTenant(VertxTestContext context) {
		test( context, getSessionFactory()
				.withTransaction( YOURS, (s, t) -> assertThrown(
						EntityNotFoundException.class,
						s.remove( s.getReference( Album.class, 2L ) ).thenCompose( v -> s.flush() )
				).thenAccept( v -> s.clear() ) )
				.thenCompose( v -> assertStored( Album.class, 2L, album ) )
		);
	}

	@Test
	public void removeReferenceOfSameTenant(VertxTestContext context) {
		test( context, getSessionFactory()
				.withTransaction( MINE, (s, t) -> s.remove( s.getReference( Album.class, 2L ) ) )
				// The entity is loaded first, to know if it belongs to the tenant
				.thenAccept( v -> assertThat( selects() ).hasSize( 1 ) )
				.thenCompose( v -> assertStored( Album.class, 2L, null ) )
		);
	}

	private static CompletionStage<?> assertStale(CompletionStage<?> operation) {
		return assertThrown( StaleObjectStateException.class, operation );
	}

	private static <T> CompletionStage<T> findWithoutFilter(Stage.Session session, Class<T> entityClass, Long id) {
		session.disableFilter( TenantIdBinder.FILTER_NAME );
		return session.find( entityClass, id )
				.thenApply( found -> {
					sqlTracker.clear();
					return found;
				} );
	}

	/**
	 * The root tenant finds the rows of every tenant
	 */
	private static <T> CompletionStage<Void> assertStored(Class<T> entityClass, Object id, T expected) {
		return getSessionFactory()
				.withSession( s -> s.find( entityClass, id ) )
				.thenAccept( found -> assertThat( found ).isEqualTo( expected ) );
	}

	private static void assertOnlyOwnershipCheck() {
		assertThat( sqlTracker.getLoggedQueries() ).hasSize( 1 ).isEqualTo( selects() );
	}

	/**
	 * An upsert also checks if the row exists, because a missing row is not an error
	 */
	private static void assertOnlyUpsertChecks() {
		assertThat( sqlTracker.getLoggedQueries() ).hasSize( 2 ).isEqualTo( selects() );
	}

	private static List<String> selects() {
		return sqlTracker.getLoggedQueries().stream()
				.filter( sql -> sql.toLowerCase( Locale.ROOT ).startsWith( "select" ) )
				.toList();
	}

	public static class RootTenantResolver implements CurrentTenantIdentifierResolver<String> {
		@Override
		public String resolveCurrentTenantIdentifier() {
			return ROOT;
		}

		@Override
		public boolean validateExistingCurrentSessions() {
			return false;
		}

		@Override
		public boolean isRoot(String tenantId) {
			return ROOT.equals( tenantId );
		}
	}

	@Entity(name = "Document")
	@Table(name = "TenantIdDocument")
	@SecondaryTable(name = "TenantIdDocumentText")
	public static class Document {
		@Id
		Long id;

		@TenantId
		String tenantId;

		String title;

		@Column(name = "content", table = "TenantIdDocumentText")
		String text;

		public Document() {
		}

		public Document(Long id, String tenantId, String title, String text) {
			this.id = id;
			this.tenantId = tenantId;
			this.title = title;
			this.text = text;
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof Document other
					&& Objects.equals( title, other.title )
					&& Objects.equals( text, other.text );
		}

		@Override
		public int hashCode() {
			return Objects.hash( title, text );
		}

		@Override
		public String toString() {
			return id + ":" + tenantId + ":" + title + ":" + text;
		}
	}

	@Entity(name = "Album")
	@Table(name = "TenantIdAlbum")
	public static class Album {
		@Id
		Long id;

		@TenantId
		String tenantId;

		@ElementCollection(fetch = FetchType.EAGER)
		Set<String> tags = new HashSet<>();

		public Album() {
		}

		public Album(Long id, String tenantId, String... tags) {
			this.id = id;
			this.tenantId = tenantId;
			this.tags.addAll( List.of( tags ) );
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof Album other
					&& Objects.equals( Set.copyOf( tags ), Set.copyOf( other.tags ) );
		}

		@Override
		public int hashCode() {
			return Set.copyOf( tags ).hashCode();
		}

		@Override
		public String toString() {
			return id + ":" + tenantId;
		}
	}

	/**
	 * An entity with a composite identifier, and without updatable columns in the table with the tenant id
	 */
	@Entity(name = "Page")
	@Table(name = "TenantIdPage")
	@SecondaryTable(name = "TenantIdPageText")
	public static class Page {
		@EmbeddedId
		PageId id;

		@TenantId
		String tenantId;

		@Column(name = "content", table = "TenantIdPageText")
		String text;

		public Page() {
		}

		public Page(PageId id, String tenantId, String text) {
			this.id = id;
			this.tenantId = tenantId;
			this.text = text;
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof Page other && Objects.equals( text, other.text );
		}

		@Override
		public int hashCode() {
			return Objects.hash( text );
		}

		@Override
		public String toString() {
			return id + ":" + tenantId + ":" + text;
		}
	}

	@Entity(name = "Media")
	@Table(name = "TenantIdMedia")
	@Inheritance(strategy = InheritanceType.JOINED)
	public static class Media {
		@Id
		Long id;

		@TenantId
		String tenantId;

		String title;

		public Media() {
		}

		public Media(Long id, String tenantId, String title) {
			this.id = id;
			this.tenantId = tenantId;
			this.title = title;
		}
	}

	/**
	 * An entity with the tenant id in the table of the superclass
	 */
	@Entity(name = "Movie")
	@Table(name = "TenantIdMovie")
	public static class Movie extends Media {
		String director;

		public Movie() {
		}

		public Movie(Long id, String tenantId, String title, String director) {
			super( id, tenantId, title );
			this.director = director;
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof Movie other
					&& Objects.equals( title, other.title )
					&& Objects.equals( director, other.director );
		}

		@Override
		public int hashCode() {
			return Objects.hash( title, director );
		}

		@Override
		public String toString() {
			return id + ":" + tenantId + ":" + title + ":" + director;
		}
	}

	@Embeddable
	public record PageId(Long bookId, Integer pageNumber) {
	}
}
