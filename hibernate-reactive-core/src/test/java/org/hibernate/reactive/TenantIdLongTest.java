/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive;

import java.util.Collection;
import java.util.List;
import java.util.Objects;

import org.hibernate.annotations.TenantId;
import org.hibernate.cfg.Configuration;
import org.hibernate.context.spi.CurrentTenantIdentifierResolver;
import org.hibernate.reactive.TenantIdCreateSessionTest.SharedTenantPool;
import org.hibernate.reactive.provider.Settings;
import org.hibernate.reactive.stage.Stage;

import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hibernate.cfg.MultiTenancySettings.MULTI_TENANT_IDENTIFIER_RESOLVER;
import static org.hibernate.cfg.MultiTenancySettings.MULTI_TENANT_RLS_ENABLED;

/**
 * Like {@link TenantIdCreateSessionTest}, but the tenant identifier is a {@link Long}:
 * the sessions created without an explicit tenant use the tenant of the resolver as it is,
 * and the tenant filter of the queries gets a {@link Long}.
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class TenantIdLongTest extends BaseReactiveTest {

	private static final long TENANT = 1L;

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( LongTenantClient.class );
	}

	@Override
	protected void setProperties(Configuration configuration) {
		super.setProperties( configuration );
		configuration.getProperties().put( MULTI_TENANT_IDENTIFIER_RESOLVER, new LongTenantResolver() );
		configuration.setProperty( Settings.SQL_CLIENT_POOL, SharedTenantPool.class.getName() );
		configuration.setProperty( MULTI_TENANT_RLS_ENABLED, false );
	}

	@Test
	public void testCreateSession(VertxTestContext context) {
		final Stage.Session session = getSessionFactory().createSession();
		test( context, session
				.createSelectionQuery( "from LongTenantClient", LongTenantClient.class ).getResultList()
				.handle( (found, e) -> e )
				.thenCompose( e -> session.close().thenApply( v -> e ) )
				.thenAccept( e -> assertThat( e ).isNull() )
		);
	}

	@Test
	public void testCreateStatelessSession(VertxTestContext context) {
		final Stage.StatelessSession session = getSessionFactory().createStatelessSession();
		test( context, session
				.createSelectionQuery( "from LongTenantClient", LongTenantClient.class ).getResultList()
				.handle( (found, e) -> e )
				.thenCompose( e -> session.close().thenApply( v -> e ) )
				.thenAccept( e -> assertThat( e ).isNull() )
		);
	}

	public static class LongTenantResolver implements CurrentTenantIdentifierResolver<Long> {
		@Override
		public Long resolveCurrentTenantIdentifier() {
			return TENANT;
		}

		@Override
		public boolean validateExistingCurrentSessions() {
			return false;
		}
	}

	@Entity(name = "LongTenantClient")
	@Table(name = "LongTenantClient")
	public static class LongTenantClient {
		@Id
		@GeneratedValue
		Long id;

		@TenantId
		Long tenantId;

		String name;

		public LongTenantClient() {
		}

		public LongTenantClient(String name) {
			this.name = name;
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof LongTenantClient other && Objects.equals( name, other.name );
		}

		@Override
		public int hashCode() {
			return Objects.hashCode( name );
		}
	}
}
