import { Injectable, OnModuleDestroy } from '@nestjs/common';
import { Pool } from 'pg';

/**
 * Simple PostgreSQL connection pool reading from BankFlow's Data Warehouse (`bankflow_dw`).
 */
@Injectable()
export class DatabaseService implements OnModuleDestroy {
  private readonly pool: Pool;

  constructor() {
    this.pool = new Pool({
      host: process.env.POSTGRES_HOST || 'postgres',
      port: Number(process.env.POSTGRES_PORT || 5432),
      database: process.env.WAREHOUSE_DB_NAME || 'bankflow_dw',
      user: process.env.WAREHOUSE_DB_USER || 'bankflow_user',
      password: process.env.WAREHOUSE_DB_PASSWORD || '',
      max: 10,
      idleTimeoutMillis: 30000,
    });
  }

  async query<T = Record<string, unknown>>(sql: string, params: unknown[] = []): Promise<T[]> {
    const result = await this.pool.query(sql, params);
    return result.rows as T[];
  }

  async onModuleDestroy(): Promise<void> {
    await this.pool.end();
  }
}
