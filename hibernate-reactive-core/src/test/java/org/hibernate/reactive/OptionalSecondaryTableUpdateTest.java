/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.Collection;
import java.util.List;
import java.util.Objects;

import org.hibernate.annotations.DynamicInsert;
import org.hibernate.annotations.DynamicUpdate;
import org.hibernate.annotations.OptimisticLocking;

import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.OptimisticLockException;
import jakarta.persistence.SecondaryTable;
import jakarta.persistence.Table;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hibernate.annotations.OptimisticLockType.DIRTY;
import static org.hibernate.reactive.testing.ReactiveAssertions.assertThrown;

/**
 * Updates of an entity with an optional secondary table, when Hibernate ORM
 * can't write the row of that table with a single merge statement.
 * Adapted from {@code AbstractOptionalSecondaryRowTest} in Hibernate ORM.
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class OptionalSecondaryTableUpdateTest extends BaseReactiveTest {

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( Shipment.class, Memo.class );
	}

	@Test
	public void clearColumnOfOptionalTable(VertxTestContext context) {
		final Shipment shipment = new Shipment( 1, "Rome", "code", "label" );
		final Shipment expected = new Shipment( 1, "Rome", "code", null );
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( shipment ) )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.find( Shipment.class, 1 )
						.thenAccept( found -> found.label = null ) ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Shipment.class, 1 ) ) )
				.thenAccept( found -> assertThat( found ).isEqualTo( expected ) )
		);
	}

	// Like clearColumnOfOptionalTable, but the update changes the main table too
	@Test
	public void clearColumnOfOptionalTableAndUpdateMainTable(VertxTestContext context) {
		final Shipment shipment = new Shipment( 1, "Rome", "code", "label" );
		final Shipment expected = new Shipment( 1, "Paris", "code", null );
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( shipment ) )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.find( Shipment.class, 1 )
						.thenAccept( found -> {
							found.destination = "Paris";
							found.label = null;
						} ) ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Shipment.class, 1 ) ) )
				.thenAccept( found -> assertThat( found ).isEqualTo( expected ) )
		);
	}

	@Test
	public void clearLastColumnOfOptionalTable(VertxTestContext context) {
		final Shipment shipment = new Shipment( 1, "Rome", null, "label" );
		final Shipment expected = new Shipment( 1, "Rome", null, null );
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( shipment ) )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.find( Shipment.class, 1 )
						.thenAccept( found -> found.label = null ) ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Shipment.class, 1 )
						.thenAccept( found -> assertThat( found ).isEqualTo( expected ) )
						.thenCompose( vv -> s
								.createNativeQuery( "select count(*) from OptionalShipmentDetail", Long.class )
								.getSingleResult() ) ) )
				.thenAccept( count -> assertThat( count ).isZero() )
		);
	}

	@Test
	public void staleClearOfColumnOfOptionalTable(VertxTestContext context) {
		final Shipment shipment = new Shipment( 1, "Rome", "code", "label" );
		final Shipment expected = new Shipment( 1, "Rome", "code", "other" );
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( shipment ) )
				.thenCompose( v -> openSession() )
				.thenCompose( session -> session
						.find( Shipment.class, 1 )
						.thenCompose( stale -> getSessionFactory()
								.withTransaction( s -> s.find( Shipment.class, 1 ).thenAccept( found -> found.label = "other" ) )
								.thenCompose( vv -> {
									stale.label = null;
									return assertThrown( OptimisticLockException.class, session.flush() );
								} ) ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Shipment.class, 1 ) ) )
				.thenAccept( found -> assertThat( found ).isEqualTo( expected ) )
		);
	}

	// With @DynamicUpdate only, Hibernate ORM can use a merge statement on the databases that support it
	@Test
	public void clearColumnsOfOptionalTableOneByOne(VertxTestContext context) {
		final Memo memo = new Memo( 1, "code", "text" );
		final Memo expected = new Memo( 1, null, "restored" );
		test( context, getSessionFactory()
				.withTransaction( s -> s.persist( memo ) )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.find( Memo.class, 1 )
						.thenAccept( found -> found.text = null ) ) )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.find( Memo.class, 1 )
						.thenAccept( found -> found.code = null ) ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s
						.createNativeQuery( "select count(*) from OptionalMemoDetail", Long.class )
						.getSingleResult() ) )
				.thenAccept( count -> assertThat( count ).isZero() )
				.thenCompose( v -> getSessionFactory().withTransaction( s -> s
						.find( Memo.class, 1 )
						.thenAccept( found -> found.text = "restored" ) ) )
				.thenCompose( v -> getSessionFactory().withSession( s -> s.find( Memo.class, 1 ) ) )
				.thenAccept( found -> assertThat( found ).isEqualTo( expected ) )
		);
	}

	@Entity(name = "Shipment")
	@Table(name = "OptionalShipment")
	@SecondaryTable(name = "OptionalShipmentDetail")
	@DynamicUpdate
	@OptimisticLocking(type = DIRTY)
	public static class Shipment {
		@Id
		Integer id;
		String destination;
		@Column(table = "OptionalShipmentDetail")
		String code;
		@Column(table = "OptionalShipmentDetail")
		String label;

		Shipment() {
		}

		Shipment(Integer id, String destination, String code, String label) {
			this.id = id;
			this.destination = destination;
			this.code = code;
			this.label = label;
		}

		@Override
		public boolean equals(Object o) {
			if ( !( o instanceof Shipment shipment ) ) {
				return false;
			}
			return Objects.equals( destination, shipment.destination )
					&& Objects.equals( code, shipment.code )
					&& Objects.equals( label, shipment.label );
		}

		@Override
		public int hashCode() {
			return Objects.hash( destination, code, label );
		}

		@Override
		public String toString() {
			return id + ":" + destination + ":" + code + ":" + label;
		}
	}

	@Entity(name = "Memo")
	@Table(name = "OptionalMemo")
	@SecondaryTable(name = "OptionalMemoDetail")
	@DynamicInsert
	@DynamicUpdate
	public static class Memo {
		@Id
		Integer id;
		@Column(table = "OptionalMemoDetail")
		String code;
		@Column(table = "OptionalMemoDetail")
		String text;

		Memo() {
		}

		Memo(Integer id, String code, String text) {
			this.id = id;
			this.code = code;
			this.text = text;
		}

		@Override
		public boolean equals(Object o) {
			if ( !( o instanceof Memo memo ) ) {
				return false;
			}
			return Objects.equals( code, memo.code )
					&& Objects.equals( text, memo.text );
		}

		@Override
		public int hashCode() {
			return Objects.hash( code, text );
		}

		@Override
		public String toString() {
			return id + ":" + code + ":" + text;
		}
	}
}
