/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.it.quarkus.qe.database;

import java.util.Collection;
import java.util.List;
import java.util.Objects;

import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(value = 10, timeUnit = MINUTES)
public class MergeWithoutConstraintsTest extends BaseReactiveIT {

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( Item.class );
	}

	// ORM registers a merge listener even when no pre-merge validation group is configured.
	@Test
	public void mergeDetachedItem(VertxTestContext context) {
		final var factory = getMutinySessionFactory();
		final Item original = new Item( 1L, "PENDING" );
		final Item changed = new Item( original.id, "DONE" );

		test( context, factory.withTransaction( session -> session.persist( original ) )
				.chain( () -> factory.withTransaction( session -> session.merge( changed ) ) )
				.invoke( merged -> assertThat( merged ).isEqualTo( changed ).isNotSameAs( changed ) )
				.chain( () -> factory.withSession( session -> session.find( Item.class, original.id ) ) )
				.invoke( found -> assertThat( found ).isEqualTo( changed ) )
		);
	}

	@Entity(name = "Item")
	static class Item {
		@Id
		Long id;
		String status;

		Item() {
		}

		Item(Long id, String status) {
			this.id = id;
			this.status = status;
		}

		@Override
		public boolean equals(Object other) {
			return other instanceof Item item && Objects.equals( status, item.status );
		}

		@Override
		public int hashCode() {
			return Objects.hashCode( status );
		}
	}
}
