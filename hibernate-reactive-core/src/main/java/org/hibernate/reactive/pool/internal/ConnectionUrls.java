/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.pool.internal;

import java.util.regex.Pattern;

/**
 * Removes the password from a connection URL, so that it can be used in logs and exception messages.
 * <p>
 * The password can be in the user info ({@code scheme://user:password@host}),
 * after the user of the Oracle thin URLs ({@code oracle:thin:user/password@host}),
 * or in a {@code pass} or {@code password} parameter, separated by {@code ?}, {@code &}, {@code ;} or {@code :}
 * (see {@link DefaultSqlClientPoolConfiguration#connectOptions}).
 */
final class ConnectionUrls {

	private static final String MASK = "***";

	private static final Pattern USER_INFO = Pattern.compile( "(://[^/?#;@:]*):[^/?#;]*@" );
	private static final Pattern ORACLE_THIN = Pattern.compile( "(?i)(:thin:[^/@:]*)/[^@]*@" );
	private static final Pattern PARAMETER = Pattern.compile( "(?i)([?&;:])(pass|password)=[^&;]*" );

	private ConnectionUrls() {
	}

	static String redact(String url) {
		if ( url == null ) {
			return null;
		}
		final String withoutUserInfoPassword = USER_INFO.matcher( url ).replaceAll( "$1:" + MASK + "@" );
		final String withoutOraclePassword = ORACLE_THIN.matcher( withoutUserInfoPassword ).replaceAll( "$1/" + MASK + "@" );
		return PARAMETER.matcher( withoutOraclePassword ).replaceAll( "$1$2=" + MASK );
	}
}
