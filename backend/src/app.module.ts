import { Module } from '@nestjs/common';
import { DatabaseService } from './database/database.service';
import { DashboardController } from './dashboard/dashboard.controller';
import { DashboardService } from './dashboard/dashboard.service';

@Module({
  controllers: [DashboardController],
  providers: [DatabaseService, DashboardService],
})
export class AppModule {}
