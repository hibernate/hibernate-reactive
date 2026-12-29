/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.pool.internal;

import java.net.URI;

import org.junit.jupiter.api.Test;

import io.vertx.sqlclient.SqlConnectOptions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The connection URL can contain the password: it must not end up in the logs or in the exception messages.
 */
public class ConnectionUrlsTest {

	private static final String SECRET = "s3cr3t";

	@Test
	public void redactUserInfo() {
		assertThat( ConnectionUrls.redact( "postgresql://hreact:" + SECRET + "@localhost:5432/hreact" ) )
				.isEqualTo( "postgresql://hreact:***@localhost:5432/hreact" );
	}

	@Test
	public void redactQueryParameters() {
		assertThat( ConnectionUrls.redact( "postgresql://localhost:5432/hreact?user=hreact&password=" + SECRET + "&loggerLevel=OFF" ) )
				.isEqualTo( "postgresql://localhost:5432/hreact?user=hreact&password=***&loggerLevel=OFF" );
		assertThat( ConnectionUrls.redact( "mysql://localhost:3306/hreact?pass=" + SECRET ) )
				.isEqualTo( "mysql://localhost:3306/hreact?pass=***" );
	}

	@Test
	public void redactSemicolonParameters() {
		// SQL Server
		assertThat( ConnectionUrls.redact( "sqlserver://localhost:1433;user=sa;password=" + SECRET + ";trustServerCertificate=true" ) )
				.isEqualTo( "sqlserver://localhost:1433;user=sa;password=***;trustServerCertificate=true" );
		// Db2
		assertThat( ConnectionUrls.redact( "db2://localhost:50000/hreact:user=hreact;password=" + SECRET + ";" ) )
				.isEqualTo( "db2://localhost:50000/hreact:user=hreact;password=***;" );
	}

	@Test
	public void redactOracleThinUser() {
		assertThat( ConnectionUrls.redact( "oracle:thin:hreact/" + SECRET + "@localhost:1521/hreact" ) )
				.isEqualTo( "oracle:thin:hreact/***@localhost:1521/hreact" );
		assertThat( ConnectionUrls.redact( "jdbc:oracle:thin:hreact/" + SECRET + "@//localhost:1521/hreact" ) )
				.isEqualTo( "jdbc:oracle:thin:hreact/***@//localhost:1521/hreact" );
		// Without a user, there's no password
		final String url = "oracle:thin:@//localhost:1521/hreact";
		assertThat( ConnectionUrls.redact( url ) ).isEqualTo( url );
	}

	@Test
	public void keepUrlWithoutPassword() {
		final String url = "postgresql://user@localhost:5432/hreact?loggerLevel=OFF";
		assertThat( ConnectionUrls.redact( url ) ).isEqualTo( url );
		assertThat( ConnectionUrls.redact( null ) ).isNull();
	}

	@Test
	public void passwordInUserInfo() {
		// The port parsing used to fail with the password in the message of the exception
		final DefaultSqlClientPoolConfiguration configuration = new DefaultSqlClientPoolConfiguration();
		final SqlConnectOptions withoutPort = configuration.connectOptions( URI.create( "postgresql://hreact:" + SECRET + "@localhost/hreact" ) );
		assertThat( withoutPort.getHost() ).isEqualTo( "localhost" );
		assertThat( withoutPort.getPort() ).isEqualTo( 5432 );
		assertThat( withoutPort.getUser() ).isEqualTo( "hreact" );
		assertThat( withoutPort.getPassword() ).isEqualTo( SECRET );
		final SqlConnectOptions withPort = configuration.connectOptions( URI.create( "mysql://hreact:" + SECRET + "@localhost:3307/hreact" ) );
		assertThat( withPort.getHost() ).isEqualTo( "localhost" );
		assertThat( withPort.getPort() ).isEqualTo( 3307 );
		assertThat( withPort.getPassword() ).isEqualTo( SECRET );
		// SQL Server doesn't read the credentials in the user info
		assertThatThrownBy( () -> configuration.connectOptions( URI.create( "sqlserver://sa:" + SECRET + "@localhost:1434;databaseName=hreact" ) ) )
				.hasMessageNotContaining( SECRET );
	}

	@Test
	public void unsupportedSchemeDoesNotExposePassword() {
		final DefaultSqlClientPoolConfiguration configuration = new DefaultSqlClientPoolConfiguration();
		assertThatThrownBy( () -> configuration.connectOptions( URI.create( "unknown://hreact:" + SECRET + "@localhost/hreact" ) ) )
				.isInstanceOf( IllegalArgumentException.class )
				.hasMessageNotContaining( SECRET );
		assertThatThrownBy( () -> configuration.connectOptions( URI.create( "unknown://localhost/hreact?password=" + SECRET ) ) )
				.isInstanceOf( IllegalArgumentException.class )
				.hasMessageNotContaining( SECRET );
	}

	@Test
	public void invalidUrlDoesNotExposePassword() {
		// The space is not valid in a URI
		assertThatThrownBy( () -> DefaultSqlClientPool.parse( "postgresql://hreact:" + SECRET + "@local host/hreact" ) )
				.isInstanceOf( IllegalArgumentException.class )
				.hasMessageNotContaining( SECRET )
				.hasMessageContaining( "Illegal character in authority" )
				.hasNoCause();
	}
}
