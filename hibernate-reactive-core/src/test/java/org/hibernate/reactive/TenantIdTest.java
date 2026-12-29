/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionStage;

import org.hibernate.PropertyValueException;
import org.hibernate.annotations.TenantId;
import org.hibernate.annotations.UpdateTimestamp;
import org.hibernate.binder.internal.TenantIdBinder;
import org.hibernate.cfg.Configuration;
import org.hibernate.context.spi.CurrentTenantIdentifierResolver;
import org.hibernate.generator.internal.CurrentTimestampGeneration;
import org.hibernate.reactive.stage.Stage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.Embeddable;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityNotFoundException;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.NoResultException;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import jakarta.persistence.criteria.CriteriaQuery;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hibernate.cfg.MultiTenancySettings.MULTI_TENANT_IDENTIFIER_RESOLVER;
import static org.hibernate.cfg.MultiTenancySettings.MULTI_TENANT_RLS_ENABLED;
import static org.hibernate.reactive.testing.ReactiveAssertions.assertThrown;

/**
 * Discriminator-based multitenancy with {@link TenantId}, with the default connection pool.
 * Unlike {@link ReactiveMultitenantTest}, all the tenants share the same tables.
 * <p>
 * Adapted from {@code org.hibernate.orm.test.tenantid.TenantIdTest} in Hibernate ORM.
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class TenantIdTest extends BaseReactiveTest {

	private static final String ROOT = "root";
	private static final String MINE = "mine";
	private static final String YOURS = "yours";

	private static final MutableClock CLOCK = new MutableClock();

	private static String currentTenant;

	// Other tests have tables with the same names as the entities
	@Override
	protected Collection<Class<?>> annotatedEntities() {
		// The order is the one for the deletion in cleanDb()
		return List.of( Account.class, Client.class, Note.class );
	}

	@Override
	protected void setProperties(Configuration configuration) {
		super.setProperties( configuration );
		configuration.getProperties().put( MULTI_TENANT_IDENTIFIER_RESOLVER, new TestTenantIdentifierResolver() );
		configuration.getProperties().put( CurrentTimestampGeneration.CLOCK_SETTING_NAME, CLOCK );
		// Only the tenant column: the row-level security of the database is a different feature
		configuration.setProperty( MULTI_TENANT_RLS_ENABLED, false );
	}

	@BeforeEach
	public void resetClock() {
		CLOCK.reset();
	}

	@Override
	protected CompletionStage<Void> cleanDb() {
		// The root tenant sees all the partitions
		currentTenant = ROOT;
		return super.cleanDb();
	}

	@Test
	public void test(VertxTestContext context) {
		final Client client = new Client( "Gavin" );
		final Account account = new Account( client );
		currentTenant = MINE;
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( client, account ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s
						.find( Account.class, account.id )
						.thenAccept( found -> assertThat( found ).isEqualTo( account ) )
						.thenCompose( vv -> s.createSelectionQuery( "from Account", Account.class ).getResultList() )
						.thenAccept( found -> assertThat( found ).containsExactly( account ) ) ) )
				.thenAccept( v -> {
					assertThat( account.tenantId ).isEqualTo( MINE );
					currentTenant = YOURS;
				} )
				.thenCompose( v -> getSessionFactory().withSession( s -> s
						.find( Account.class, account.id )
						.thenAccept( found -> assertThat( found ).isNull() )
						.thenCompose( vv -> s.createSelectionQuery( "from Account", Account.class ).getResultList() )
						.thenAccept( found -> assertThat( found ).isEmpty() )
						.thenAccept( vv -> s.disableFilter( TenantIdBinder.FILTER_NAME ) )
						.thenCompose( vv -> s.find( Account.class, account.id ) )
						.thenAccept( found -> assertThat( found ).isEqualTo( account ) )
						.thenCompose( vv -> s.createSelectionQuery( "from Account", Account.class ).getResultList() )
						.thenAccept( found -> assertThat( found ).containsExactly( account ) ) ) )
		);
	}

	@Test
	public void testRoot(VertxTestContext context) {
		final Client client = new Client( "Gavin" );
		final Account account = new Account( client );
		final Client rootClient = new Client( "Sacha" );
		final Account rootAccount = new Account( rootClient );
		currentTenant = ROOT;
		test( context, getSessionFactory()
				.withSession( s -> s.createSelectionQuery( "from Account", Account.class ).getResultList() )
				.thenAccept( found -> assertThat( found ).isEmpty() )
				.thenAccept( v -> currentTenant = MINE )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s.persist( client, account ) ) )
				.thenAccept( v -> assertThat( account.tenantId ).isEqualTo( MINE ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s
						.find( Account.class, account.id )
						.thenAccept( found -> assertThat( found ).isEqualTo( account ) )
						.thenCompose( vv -> s.createSelectionQuery( "from Account", Account.class ).getResultList() )
						.thenAccept( found -> assertThat( found ).containsExactly( account ) ) ) )
				// The root tenant finds the entities of the other tenants
				.thenAccept( v -> currentTenant = ROOT )
				.thenCompose( v -> getSessionFactory().withSession( s -> s
						.find( Account.class, account.id )
						.thenAccept( found -> assertThat( found ).isEqualTo( account ) )
						.thenCompose( vv -> s.createSelectionQuery( "from Account", Account.class ).getResultList() )
						.thenAccept( found -> assertThat( found ).containsExactly( account ) ) ) )
				// And its own entities
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s.persist( rootClient, rootAccount ) ) )
				.thenAccept( v -> assertThat( rootAccount.tenantId ).isEqualTo( ROOT ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s
						.find( Account.class, rootAccount.id )
						.thenAccept( found -> assertThat( found ).isEqualTo( rootAccount ) )
						.thenCompose( vv -> s.createSelectionQuery( "from Account", Account.class ).getResultList() )
						.thenAccept( found -> assertThat( found ).containsExactlyInAnyOrder( account, rootAccount ) ) ) )
		);
	}

	@Test
	public void testErrorOnInsert(VertxTestContext context) {
		final Client client = new Client( "Gavin" );
		final Account account = new Account( client );
		account.tenantId = YOURS;
		currentTenant = MINE;
		test( context, assertThrown(
				PropertyValueException.class,
				getSessionFactory().withTransaction( s -> s.persist( client, account ) )
		) );
	}

	@Test
	public void testErrorOnUpdate(VertxTestContext context) {
		final Client client = new Client( "Gavin" );
		final Account account = new Account( client );
		currentTenant = MINE;
		test( context, getSessionFactory()
				.withTransaction( s -> s
						.persist( client, account )
						.thenAccept( v -> {
							account.tenantId = YOURS;
							client.tenantId = YOURS;
							client.name = "Steve";
						} ) )
				// Like in Hibernate ORM, the change of the tenant id is ignored, not rejected
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Account.class, account.id ) ) )
				.thenAccept( found -> {
					assertThat( found ).isNotNull();
					assertThat( account.tenantId ).isEqualTo( MINE );
					assertThat( account.client.name ).isEqualTo( "Steve" );
					assertThat( account.client.tenantId ).isEqualTo( MINE );
				} )
		);
	}

	@Test
	public void testEmbeddedTenantId(VertxTestContext context) {
		final Note note = new Note();
		currentTenant = MINE;
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( note ) )
				.thenAccept( v -> {
					assertThat( note.state.tenantId ).isEqualTo( MINE );
					assertThat( note.state.updated ).isNotNull();
					CLOCK.tick();
					CLOCK.tick();
				} )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.find( Note.class, note.id )
						.thenAccept( found -> {
							assertThat( found.state.tenantId ).isEqualTo( MINE );
							assertThat( found.state.updated ).isEqualTo( note.state.updated );
							assertThat( found.state.deleted ).isFalse();
							found.state.deleted = true;
						} ) ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Note.class, note.id ) ) )
				.thenAccept( found -> {
					assertThat( found.state.tenantId ).isEqualTo( MINE );
					assertThat( found.state.updated ).isNotEqualTo( note.state.updated );
					assertThat( found.state.deleted ).isTrue();
				} )
		);
	}

	@Test
	public void testExplicitTenantId(VertxTestContext context) {
		final Note mine = new Note();
		final Note yours = new Note();
		currentTenant = MINE;
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( mine ) )
				.thenAccept( v -> currentTenant = YOURS )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s.persist( yours ) ) )
				.thenAccept( v -> {
					assertThat( mine.state.tenantId ).isEqualTo( MINE );
					assertThat( yours.state.tenantId ).isEqualTo( YOURS );
					currentTenant = null;
				} )
				// The tenant id of the session has priority over the resolver
				.thenCompose( v -> getSessionFactory().withSession( MINE, s -> s
						.find( Note.class, mine.id )
						.thenAccept( found -> assertThat( found.state.tenantId ).isEqualTo( MINE ) )
						.thenCompose( vv -> s.find( Note.class, yours.id ) )
						.thenAccept( found -> assertThat( found ).isNull() )
						.thenCompose( vv -> s
								.createSelectionQuery( "from Note where id = :id", Note.class )
								.setParameter( "id", mine.id )
								.getSingleResult() )
						.thenAccept( found -> assertThat( found.state.tenantId ).isEqualTo( MINE ) )
						.thenCompose( vv -> assertThrown( NoResultException.class, s
								.createSelectionQuery( "from Note where id = :id", Note.class )
								.setParameter( "id", yours.id )
								.getSingleResult() ) ) ) )
		);
	}

	@Test
	public void tenantFilterWithStatelessSession(VertxTestContext context) {
		final Note note1 = new Note();
		final Note note2 = new Note();
		currentTenant = MINE;
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( note1, note2 ) )
				.thenCompose( v -> getSessionFactory().withStatelessTransaction( TenantIdTest::listAllNotes ) )
				.thenAccept( found -> assertThat( found ).hasSize( 2 ) )
				.thenAccept( v -> currentTenant = YOURS )
				.thenCompose( v -> getSessionFactory().withStatelessTransaction( s -> listAllNotes( s )
						.thenAccept( found -> assertThat( found ).isEmpty() )
						.thenCompose( vv -> assertThrown( EntityNotFoundException.class, s.get( Note.class, note1.id ) ) ) ) )
		);
	}

	@Test
	public void testStatelessOperations(VertxTestContext context) {
		final Client client = new Client( "Gavin" );
		currentTenant = MINE;
		test( context, getSessionFactory()
				.withStatelessTransaction( s -> s.insert( client ) )
				.thenAccept( v -> {
					assertThat( client.tenantId ).isEqualTo( MINE );
					client.name = "Steve";
				} )
				.thenCompose( v -> getSessionFactory().withStatelessTransaction( s -> s.update( client ) ) )
				.thenCompose( v -> getSessionFactory().withStatelessSession( s -> s.get( Client.class, client.id ) ) )
				.thenAccept( found -> assertThat( found ).isEqualTo( client ) )
				// The entity belongs to another tenant
				.thenAccept( v -> {
					currentTenant = YOURS;
					client.name = "Jan";
				} )
				.thenCompose( v -> assertThrown( PropertyValueException.class, getSessionFactory()
						.withStatelessTransaction( s -> s.update( client ) ) ) )
				.thenCompose( v -> assertThrown( PropertyValueException.class, getSessionFactory()
						.withStatelessTransaction( s -> s.delete( client ) ) ) )
				.thenAccept( v -> currentTenant = MINE )
				.thenCompose( v -> getSessionFactory().withStatelessSession( s -> s.get( Client.class, client.id ) ) )
				.thenAccept( found -> assertThat( found.name ).isEqualTo( "Steve" ) )
				.thenCompose( v -> getSessionFactory().withStatelessTransaction( s -> s.delete( client ) ) )
				.thenCompose( v -> getSessionFactory().withStatelessSession( s -> s
						.createSelectionQuery( "from Client", Client.class )
						.getResultList() ) )
				.thenAccept( found -> assertThat( found ).isEmpty() )
		);
	}

	@Test
	public void testStatelessInsertWithOtherTenant(VertxTestContext context) {
		final Client client = new Client( "Gavin" );
		client.tenantId = YOURS;
		currentTenant = MINE;
		test( context, assertThrown(
				PropertyValueException.class,
				getSessionFactory().withStatelessTransaction( s -> s.insert( client ) )
		) );
	}

	@Test
	public void testChangeTenantId(VertxTestContext context) {
		// Hibernate ORM shares the connection between the two sessions, but the result is the same
		currentTenant = MINE;
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( new Client( "Gavin" ) ) )
				.thenCompose( v -> getSessionFactory().withTransaction( YOURS, (s, t) -> s.persist( new Client( "Jan" ) ) ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> assertTenantClients( s, MINE ) ) )
				.thenCompose( v -> getSessionFactory().withSession( YOURS, s -> assertTenantClients( s, YOURS ) ) )
		);
	}

	/**
	 * Unlike {@link #testChangeTenantId}, the session is created with {@code createSession(String)}:
	 * the explicit tenant must be the tenant of the session, not only the one of the connection.
	 */
	@Test
	public void testCreateSessionWithTenant(VertxTestContext context) {
		final Client client = new Client( "Gavin" );
		currentTenant = MINE;
		final Stage.Session session = getSessionFactory().createSession( YOURS );
		test( context, session
				.withTransaction( t -> session.persist( client ) )
				.handle( (v, e) -> e )
				.thenCompose( e -> session.close().thenApply( v -> e ) )
				.thenAccept( e -> {
					assertThat( e ).isNull();
					assertThat( client.tenantId ).isEqualTo( YOURS );
				} )
		);
	}

	/**
	 * Same as {@link #testCreateSessionWithTenant}, for a stateless session.
	 */
	@Test
	public void testCreateStatelessSessionWithTenant(VertxTestContext context) {
		final Client client = new Client( "Gavin" );
		currentTenant = MINE;
		final Stage.StatelessSession session = getSessionFactory().createStatelessSession( YOURS );
		test( context, session
				.withTransaction( t -> session.insert( client ) )
				.handle( (v, e) -> e )
				.thenCompose( e -> session.close().thenApply( v -> e ) )
				.thenAccept( e -> {
					assertThat( e ).isNull();
					assertThat( client.tenantId ).isEqualTo( YOURS );
				} )
		);
	}

	@Test
	public void testMutationQuery(VertxTestContext context) {
		final Note mine = new Note();
		final Note yours = new Note();
		currentTenant = MINE;
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( mine ) )
				.thenAccept( v -> currentTenant = YOURS )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s.persist( yours ) ) )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.createMutationQuery( "delete from Note" )
						.executeUpdate() ) )
				.thenAccept( deleted -> assertThat( deleted ).isEqualTo( 1 ) )
				.thenCompose( v -> getSessionFactory().withStatelessTransaction( s -> s
						.createMutationQuery( "update Note set state.deleted = true" )
						.executeUpdate() ) )
				.thenAccept( updated -> assertThat( updated ).isEqualTo( 0 ) )
				.thenAccept( v -> currentTenant = MINE )
				.thenCompose( v -> getSessionFactory().withStatelessTransaction( TenantIdTest::listAllNotes ) )
				.thenAccept( found -> {
					assertThat( found ).hasSize( 1 );
					assertThat( found.get( 0 ).state.deleted ).isFalse();
				} )
		);
	}

	private static CompletionStage<Void> assertTenantClients(Stage.Session session, String tenantId) {
		return session.createSelectionQuery( "from Client", Client.class ).getResultList()
				.thenAccept( found -> {
					assertThat( found ).hasSize( 1 );
					assertThat( found.get( 0 ).tenantId ).isEqualTo( tenantId );
					session.disableFilter( TenantIdBinder.FILTER_NAME );
				} )
				.thenCompose( v -> session.createSelectionQuery( "from Client", Client.class ).getResultList() )
				.thenAccept( found -> assertThat( found ).hasSize( 2 ) );
	}

	private static CompletionStage<List<Note>> listAllNotes(Stage.StatelessSession session) {
		final CriteriaQuery<Note> query = session.getFactory().getCriteriaBuilder().createQuery( Note.class );
		query.from( Note.class );
		return session.createQuery( query ).getResultList();
	}

	public static class TestTenantIdentifierResolver implements CurrentTenantIdentifierResolver<String> {
		@Override
		public String resolveCurrentTenantIdentifier() {
			return currentTenant;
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

	/**
	 * A clock that only moves when we tell it to
	 */
	private static class MutableClock extends Clock {
		private static final Instant START = Instant.now().truncatedTo( ChronoUnit.SECONDS );

		private Instant instant = START;

		void reset() {
			instant = START;
		}

		void tick() {
			instant = instant.plusSeconds( 1 );
		}

		@Override
		public ZoneId getZone() {
			return ZoneOffset.UTC;
		}

		@Override
		public Clock withZone(ZoneId zone) {
			throw new UnsupportedOperationException();
		}

		@Override
		public Instant instant() {
			return instant;
		}
	}

	@Entity(name = "Account")
	@Table(name = "TenantIdAccount")
	public static class Account {
		@Id
		@GeneratedValue
		Long id;

		@TenantId
		String tenantId;

		@ManyToOne(optional = false)
		Client client;

		public Account() {
		}

		public Account(Client client) {
			this.client = client;
		}

		@Override
		public boolean equals(Object o) {
			if ( !( o instanceof Account account ) ) {
				return false;
			}
			return Objects.equals( tenantId, account.tenantId )
					&& Objects.equals( client, account.client );
		}

		@Override
		public int hashCode() {
			return Objects.hash( tenantId, client );
		}

		@Override
		public String toString() {
			return id + ":" + tenantId + ":" + client;
		}
	}

	@Entity(name = "Client")
	@Table(name = "TenantIdClient")
	public static class Client {
		@Id
		@GeneratedValue
		Long id;

		String name;

		@TenantId
		String tenantId;

		@OneToMany(mappedBy = "client")
		Set<Account> accounts = new HashSet<>();

		public Client() {
		}

		public Client(String name) {
			this.name = name;
		}

		@Override
		public boolean equals(Object o) {
			if ( !( o instanceof Client client ) ) {
				return false;
			}
			return Objects.equals( name, client.name )
					&& Objects.equals( tenantId, client.tenantId );
		}

		@Override
		public int hashCode() {
			return Objects.hash( name, tenantId );
		}

		@Override
		public String toString() {
			return id + ":" + tenantId + ":" + name;
		}
	}

	@Entity(name = "Note")
	@Table(name = "TenantIdNote")
	public static class Note {
		@Id
		@GeneratedValue
		Long id;

		State state = new State();
	}

	@Embeddable
	public static class State {
		boolean deleted;

		@TenantId
		String tenantId;

		@UpdateTimestamp
		Instant updated;
	}
}
