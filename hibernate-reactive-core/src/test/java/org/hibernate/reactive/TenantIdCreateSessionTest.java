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
import org.hibernate.reactive.pool.internal.DefaultSqlClientPool;
import org.hibernate.reactive.provider.Settings;
import org.hibernate.reactive.stage.Stage;

import org.junit.jupiter.api.Test;

import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxTestContext;
import io.vertx.sqlclient.Pool;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hibernate.cfg.MultiTenancySettings.MULTI_TENANT_IDENTIFIER_RESOLVER;
import static org.hibernate.cfg.MultiTenancySettings.MULTI_TENANT_RLS_ENABLED;

/**
 * The sessions created for an explicit tenant have that tenant, not the one of the resolver.
 */
@Timeout(value = 10, timeUnit = MINUTES)
public class TenantIdCreateSessionTest extends BaseReactiveTest {

	private static final String MINE = "mine";
	private static final String YOURS = "yours";

	@Override
	protected Collection<Class<?>> annotatedEntities() {
		return List.of( CreateSessionClient.class );
	}

	@Override
	protected void setProperties(Configuration configuration) {
		super.setProperties( configuration );
		configuration.getProperties().put( MULTI_TENANT_IDENTIFIER_RESOLVER, new MineResolver() );
		configuration.setProperty( Settings.SQL_CLIENT_POOL, SharedTenantPool.class.getName() );
		configuration.setProperty( MULTI_TENANT_RLS_ENABLED, false );
	}

	@Test
	public void testCreateSessionWithTenant(VertxTestContext context) {
		final CreateSessionClient client = new CreateSessionClient( "Gavin" );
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

	@Test
	public void testCreateStatelessSessionWithTenant(VertxTestContext context) {
		final CreateSessionClient client = new CreateSessionClient( "Gavin" );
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

	/**
	 * The default pool doesn't support tenants: all the tenants share its connections
	 */
	public static class SharedTenantPool extends DefaultSqlClientPool {
		@Override
		protected Pool getTenantPool(String tenantId) {
			return getPool();
		}
	}

	public static class MineResolver implements CurrentTenantIdentifierResolver<String> {
		@Override
		public String resolveCurrentTenantIdentifier() {
			return MINE;
		}

		@Override
		public boolean validateExistingCurrentSessions() {
			return false;
		}
	}

	@Entity(name = "CreateSessionClient")
	@Table(name = "CreateSessionClient")
	public static class CreateSessionClient {
		@Id
		@GeneratedValue
		Long id;

		String name;

		@TenantId
		String tenantId;

		public CreateSessionClient() {
		}

		public CreateSessionClient(String name) {
			this.name = name;
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof CreateSessionClient other && Objects.equals( name, other.name );
		}

		@Override
		public int hashCode() {
			return Objects.hashCode( name );
		}
	}
}
