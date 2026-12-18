/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.Objects;
import java.util.function.Function;

import org.hibernate.annotations.Cache;
import org.hibernate.cfg.Configuration;
import org.hibernate.cfg.Environment;
import org.hibernate.reactive.mutiny.Mutiny;
import org.hibernate.stat.Statistics;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Uni;
import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.Cacheable;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hibernate.annotations.CacheConcurrencyStrategy.READ_WRITE;
import static org.hibernate.cfg.AvailableSettings.GENERATE_STATISTICS;

/**
 * Deleting an entity in a {@code READ_WRITE} region locks its cache entry,
 * and the delete must release only its own lock when its transaction completes.
 * <p>
 * In these tests, another transaction refreshes the entity and keeps its own lock
 * on the same entry while the delete runs. When the delete completes, the entry must
 * stay locked until the other transaction completes too, so the cache must not accept
 * the values that other sessions read from the database in the meantime.
 * If the delete releases the lock of the other transaction, the cache accepts them.
 * <p>
 * {@link CacheTest} covers a {@code NONSTRICT_READ_WRITE} region, where entries aren't locked.
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class ReadWriteCacheDeleteTest extends BaseReactiveTest {

	private final Book snowCrash = new Book( 1, "Snow Crash" );

	@Override
	protected Configuration constructConfiguration() {
		Configuration configuration = super.constructConfiguration();
		configuration.addAnnotatedClass( Book.class );
		configuration.setProperty( GENERATE_STATISTICS, "true" );
		configuration.setProperty( Environment.USE_SECOND_LEVEL_CACHE, "true" );
		configuration.setProperty( Environment.CACHE_REGION_FACTORY, "org.hibernate.cache.jcache.JCacheRegionFactory" );
		configuration.setProperty( "hibernate.javax.cache.provider", "org.ehcache.jsr107.EhcacheCachingProvider" );
		configuration.setProperty( "hibernate.javax.cache.uri", "/ehcache.xml" );
		return configuration;
	}

	@AfterEach
	public void closeFactory() {
		// Start each test with an empty cache
		getSessionFactory().close();
	}

	@Test
	public void testDeleteCommittedWhileEntryIsLocked(VertxTestContext context) {
		test( context, getMutinySessionFactory()
				.withTransaction( s -> s.persist( snowCrash ) )
				.chain( () -> inNewSession( locker -> locker.withTransaction( lockerTx -> lockCacheEntry( locker )
						.chain( () -> inNewSession( s -> s.withTransaction( tx -> s
								.find( Book.class, snowCrash.id )
								.call( s::remove ) ) ) )
						// Insert a row with the same id, so that the next session has something to read
						.chain( () -> inNewSession( s -> s.withTransaction( tx -> s
								.persist( new Book( snowCrash.id, snowCrash.title ) ) ) ) )
						.chain( this::assertCacheRefusesValuesFromTheDatabase )
				) ) )
		);
	}

	@Test
	public void testDeleteRolledBackWhileEntryIsLocked(VertxTestContext context) {
		test( context, getMutinySessionFactory()
				.withTransaction( s -> s.persist( snowCrash ) )
				.chain( () -> inNewSession( locker -> locker.withTransaction( lockerTx -> lockCacheEntry( locker )
						.chain( () -> inNewSession( s -> s.withTransaction( tx -> s
								.find( Book.class, snowCrash.id )
								.call( s::remove )
								.call( s::flush )
								.invoke( tx::markForRollback ) ) ) )
						.chain( this::assertCacheRefusesValuesFromTheDatabase )
				) ) )
		);
	}

	/**
	 * Run the work in a new session, instead of the one bound to the current reactive stream.
	 */
	private static <T> Uni<T> inNewSession(Function<Mutiny.Session, Uni<T>> work) {
		return getMutinySessionFactory().openSession()
				.chain( session -> work.apply( session ).eventually( session::close ) );
	}

	/**
	 * Refreshing an entity locks its cache entry.
	 */
	private Uni<Void> lockCacheEntry(Mutiny.Session locker) {
		return locker.find( Book.class, snowCrash.id ).call( locker::refresh ).replaceWithVoid();
	}

	private Uni<Void> assertCacheRefusesValuesFromTheDatabase() {
		final Statistics statistics = getMutinySessionFactory().getStatistics();
		statistics.clear();
		return inNewSession( s -> s.find( Book.class, snowCrash.id ) )
				.invoke( found -> {
					assertThat( found ).isEqualTo( snowCrash );
					assertThat( statistics.getSecondLevelCachePutCount() ).isZero();
				} )
				.replaceWithVoid();
	}

	@Entity(name = "Book")
	@Table(name = "ReadWriteCacheDeleteTest_Book")
	@Cacheable
	@Cache(region = "read-write", usage = READ_WRITE)
	static class Book {
		@Id
		Integer id;
		String title;

		public Book() {
		}

		public Book(Integer id, String title) {
			this.id = id;
			this.title = title;
		}

		@Override
		public boolean equals(Object o) {
			if ( this == o ) {
				return true;
			}
			if ( o == null || getClass() != o.getClass() ) {
				return false;
			}
			Book book = (Book) o;
			return Objects.equals( title, book.title );
		}

		@Override
		public int hashCode() {
			return Objects.hashCode( title );
		}
	}
}
