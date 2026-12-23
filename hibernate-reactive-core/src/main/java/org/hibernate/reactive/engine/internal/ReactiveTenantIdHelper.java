/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.engine.internal;

import java.util.concurrent.CompletionStage;

import org.hibernate.StaleObjectStateException;
import org.hibernate.engine.internal.TenantIdHelper;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.persister.entity.EntityPersister;
import org.hibernate.reactive.loader.ast.internal.ReactiveTenantIdLoader;
import org.hibernate.reactive.persister.entity.internal.ReactiveAbstractEntityPersister;

import static org.hibernate.reactive.util.internal.CompletionStages.voidFuture;

/**
 * Reactive version of the checks in {@link TenantIdHelper} that need to query the database.
 */
public final class ReactiveTenantIdHelper {

	private ReactiveTenantIdHelper() {
	}

	/**
	 * Check that the stored row exists and belongs to the tenant of the session, before changing the tables
	 * without the tenant column: secondary tables and collection tables.
	 * The state of the entity cannot establish the ownership of a row.
	 *
	 * @see TenantIdHelper#checkStoredTenantOwnership(Object, EntityPersister, SharedSessionContractImplementor, TenantIdHelper.MissingRowPolicy)
	 */
	public static CompletionStage<Void> checkStoredTenantOwnership(
			Object id,
			EntityPersister persister,
			SharedSessionContractImplementor session) {
		TenantIdHelper.validateIdentifierTenant( id, persister, session );
		final ReactiveTenantIdLoader loader = ( (ReactiveAbstractEntityPersister) persister ).getReactiveTenantIdLoader();
		if ( loader == null || session.isRootTenant() ) {
			return voidFuture();
		}
		final boolean lock = session.isTransactionInProgress()
				&& ( persister.hasMultipleTables() || persister.hasOwnedCollections() );
		return loader.reactiveBelongsToTenant( id, lock, session )
				.thenAccept( belongsToTenant -> {
					if ( !belongsToTenant ) {
						throw new StaleObjectStateException( persister.getEntityName(), id );
					}
				} );
	}
}
