/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright Red Hat Inc. and Hibernate Authors
 */
package org.hibernate.reactive.loader.ast.internal;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.CompletionStage;

import org.hibernate.JDBCException;
import org.hibernate.LockMode;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.metamodel.mapping.JdbcMapping;
import org.hibernate.metamodel.mapping.SelectableMapping;
import org.hibernate.persister.entity.EntityPersister;
import org.hibernate.persister.entity.mutation.EntityTableMapping;
import org.hibernate.reactive.adaptor.internal.PreparedStatementAdaptor;
import org.hibernate.reactive.session.ReactiveConnectionSupplier;
import org.hibernate.sql.SimpleSelect;
import org.hibernate.temporal.TemporalTableStrategy;

/**
 * A reactive version of {@link org.hibernate.loader.ast.internal.TenantIdLoader}, limited to the queries
 * that check if the stored row of an entity exists and belongs to the tenant of the session.
 * <p>
 * Hibernate ORM doesn't expose the SQL of its loader, so we have to generate it again.
 */
public class ReactiveTenantIdLoader {

	private final EntityPersister persister;
	private final SelectableMapping tenantIdColumn;
	private final String ownerSql;
	private final String tenantSql;
	private final String lockedTenantSql;

	public ReactiveTenantIdLoader(EntityPersister persister) {
		this.persister = persister;
		this.tenantIdColumn = persister.getTenantIdMapping().getAttributeMapping().getSelectable( 0 );
		this.ownerSql = createSql( false, LockMode.NONE );
		this.tenantSql = createSql( true, LockMode.NONE );
		this.lockedTenantSql = createSql( true, LockMode.PESSIMISTIC_WRITE );
	}

	/**
	 * @return {@code false} if the row belongs to another tenant, or if it doesn't exist
	 *
	 * @see org.hibernate.loader.ast.internal.TenantIdLoader#belongsToTenant(Object, boolean, SharedSessionContractImplementor)
	 */
	public CompletionStage<Boolean> reactiveBelongsToTenant(Object id, boolean lock, SharedSessionContractImplementor session) {
		final String sql = lock ? lockedTenantSql : tenantSql;
		final Object[] params = PreparedStatementAdaptor.bind( statement -> {
			persister.getIdentifierType().nullSafeSet( statement, id, 1, session );
			final JdbcMapping jdbcMapping = tenantIdColumn.getJdbcMapping();
			//noinspection unchecked
			jdbcMapping.getJdbcValueBinder().bind(
					statement,
					jdbcMapping.convertToRelationalValue( session.getTenantIdentifierValue() ),
					persister.getIdentifierMapping().getJdbcTypeCount() + 1,
					session
			);
		} );
		return ( (ReactiveConnectionSupplier) session ).getReactiveConnection()
				.selectJdbc( sql, params )
				.thenApply( ReactiveTenantIdLoader::hasRow );
	}

	/**
	 * @return {@code true} if there is a row with the identifier, whatever its tenant is
	 *
	 * @see org.hibernate.loader.ast.internal.TenantIdLoader#rowExists(Object, SharedSessionContractImplementor)
	 */
	public CompletionStage<Boolean> reactiveRowExists(Object id, SharedSessionContractImplementor session) {
		final Object[] params = PreparedStatementAdaptor.bind(
				statement -> persister.getIdentifierType().nullSafeSet( statement, id, 1, session )
		);
		return ( (ReactiveConnectionSupplier) session ).getReactiveConnection()
				.selectJdbc( ownerSql, params )
				.thenApply( ReactiveTenantIdLoader::hasRow );
	}

	private static boolean hasRow(ResultSet resultSet) {
		try {
			return resultSet.next();
		}
		catch (SQLException e) {
			//can never happen
			throw new JDBCException( "error reading tenant id", e );
		}
	}

	/**
	 * @see org.hibernate.loader.ast.internal.TenantIdLoader#createSql(boolean, boolean)
	 */
	private String createSql(boolean restrictTenant, LockMode lockMode) {
		final String tableName = persister.physicalTableNameForMutation( tenantIdColumn );
		final SimpleSelect select = new SimpleSelect( persister.getFactory() )
				.setTableName( tableName )
				.addColumn( tenantIdColumn.getSelectionExpression() )
				.setLockMode( lockMode );
		for ( EntityTableMapping table : persister.getTableMappings() ) {
			if ( tableName.equals( table.getTableName() ) ) {
				table.getKeyMapping().getKeyColumns()
						.forEach( column -> select.addRestriction( column.getColumnName() ) );
				break;
			}
		}
		if ( restrictTenant ) {
			select.addRestriction( tenantIdColumn.getSelectionExpression() );
		}
		// Select only the current row when history shares the entity's physical table
		if ( persister.getTemporalMapping() != null
				&& persister.getFactory().getSessionFactoryOptions().getTemporalTableStrategy() == TemporalTableStrategy.SINGLE_TABLE ) {
			select.addWhereToken( persister.getTemporalMapping().getEndingColumnMapping().getSelectionExpression() + " is null" );
		}
		return select.toStatementString();
	}
}
