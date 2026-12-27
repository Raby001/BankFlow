import { Injectable } from '@nestjs/common';
import { DatabaseService } from '../database/database.service';

@Injectable()
export class DashboardService {
  constructor(private readonly db: DatabaseService) {}

  async checkHealth() {
    await this.db.query('SELECT 1');
    return { status: 'ok', service: 'bankflow-backend' };
  }

  /**
   * Dashboard 1: Executive Overview
   * Returns top KPI cards, monthly cashflow trend, and transaction breakdown by type.
   */
  async getOverview() {
    const [kpisRows, monthlyTrend, byType] = await Promise.all([
      this.db.query(`
        SELECT
          (SELECT COUNT(*)::int FROM dw.fact_transactions)                                        AS total_transactions,
          (SELECT COALESCE(SUM(amount_usd), 0)::float FROM dw.fact_transactions)                  AS total_volume_usd,
          (SELECT COALESCE(SUM(total_deposits_usd), 0)::float FROM dw.gold_monthly_transaction_summary)    AS total_deposits_usd,
          (SELECT COALESCE(SUM(total_withdrawals_usd), 0)::float FROM dw.gold_monthly_transaction_summary) AS total_withdrawals_usd,
          (SELECT COALESCE(SUM(net_cashflow_usd), 0)::float FROM dw.gold_monthly_transaction_summary)      AS net_cashflow_usd,
          (SELECT COUNT(*)::int FROM dw.dim_customer)                                             AS total_customers,
          (SELECT COUNT(*)::int FROM dw.dim_account)                                              AS total_accounts,
          (SELECT COUNT(*)::int FROM dw.dim_branch)                                               AS total_branches
      `),
      this.db.query(`
        SELECT
          year_month,
          transaction_count::int,
          active_accounts::int,
          active_customers::int,
          total_amount_usd::float,
          total_deposits_usd::float,
          total_withdrawals_usd::float,
          net_cashflow_usd::float
        FROM dw.gold_monthly_transaction_summary
        ORDER BY year_month ASC
      `),
      this.db.query(`
        SELECT
          transaction_type_code,
          transaction_type_name,
          cashflow_direction,
          transaction_count::int,
          total_volume_usd::float,
          avg_transaction_usd::float,
          pct_of_transactions::float
        FROM dw.vw_transaction_volume_by_type
        ORDER BY total_volume_usd DESC
      `),
    ]);

    return {
      kpis: kpisRows[0] || {},
      monthlyTrend,
      byType,
    };
  }

  /**
   * Dashboard 2: Branches & Customers
   * Returns branch performance ranking, account activity tiers, and top customers.
   */
  async getBranchesAndCustomers() {
    const [branches, activityTiers, topCustomers] = await Promise.all([
      this.db.query(`
        SELECT
          bp.volume_rank::int,
          b.branch_id,
          b.branch_name,
          b.city,
          b.state,
          b.region,
          bp.total_accounts::int,
          bp.active_customers::int,
          bp.transaction_count::int,
          bp.total_volume_usd::float,
          bp.total_deposits_usd::float,
          bp.total_withdrawals_usd::float,
          bp.net_deposit_flow_usd::float
        FROM dw.gold_branch_performance bp
        JOIN dw.dim_branch b ON b.branch_key = bp.branch_key
        ORDER BY bp.volume_rank ASC
      `),
      this.db.query(`
        SELECT
          activity_tier,
          COUNT(*)::int                       AS account_count,
          COALESCE(SUM(transaction_count), 0)::int AS total_transactions,
          COALESCE(SUM(net_flow_usd), 0)::float    AS total_net_flow_usd
        FROM dw.gold_account_activity
        GROUP BY activity_tier
        ORDER BY
          CASE activity_tier
            WHEN 'high' THEN 1
            WHEN 'medium' THEN 2
            WHEN 'low' THEN 3
            ELSE 4
          END
      `),
      this.db.query(`
        SELECT
          c.customer_id,
          c.full_name,
          c.customer_segment,
          c.state,
          ca.account_count::int,
          ca.transaction_count::int,
          ca.total_volume_usd::float,
          ca.total_deposits_usd::float,
          ca.total_withdrawals_usd::float
        FROM dw.gold_customer_activity ca
        JOIN dw.dim_customer c ON c.customer_key = ca.customer_key
        ORDER BY ca.total_volume_usd DESC
        LIMIT 10
      `),
    ]);

    return {
      branches,
      activityTiers,
      topCustomers,
    };
  }

  /**
   * Dashboard 3: Pipeline Health & Data Quality Reconciliation
   * Returns recent ETL runs and entity-level reconciliation for the latest run.
   */
  async getPipelineHealth() {
    const runs = await this.db.query<{ run_id: string }>(`
      SELECT
        run_id,
        dag_id,
        batch_id,
        status,
        started_at,
        finished_at,
        duration_seconds::float,
        records_extracted::int,
        records_processed::int,
        records_rejected::int,
        records_loaded::int,
        error_message
      FROM audit.pipeline_runs
      ORDER BY started_at DESC
      LIMIT 10
    `);

    const latestRunId = runs[0]?.run_id;
    const reconciliation = latestRunId
      ? await this.db.query(
          `
          SELECT
            entity_name,
            bronze_row_count::int,
            silver_row_count::int,
            quarantine_row_count::int,
            warehouse_row_count::int,
            bronze_total_amount::float,
            silver_total_amount_usd::float,
            warehouse_total_amount_usd::float,
            quarantine_breakdown,
            reconciliation_status,
            explanation,
            checked_at
          FROM audit.reconciliation_logs
          WHERE run_id = $1
          ORDER BY entity_name ASC
          `,
          [latestRunId],
        )
      : [];

    return {
      latestRunId: latestRunId || null,
      runs,
      reconciliation,
    };
  }
}
