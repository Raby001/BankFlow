import { Controller, Get } from '@nestjs/common';
import { DashboardService } from './dashboard.service';

@Controller()
export class DashboardController {
  constructor(private readonly dashboardService: DashboardService) {}

  @Get('health')
  health() {
    return this.dashboardService.checkHealth();
  }

  @Get('dashboard/overview')
  getOverview() {
    return this.dashboardService.getOverview();
  }

  @Get('dashboard/branches-customers')
  getBranchesAndCustomers() {
    return this.dashboardService.getBranchesAndCustomers();
  }

  @Get('dashboard/pipeline')
  getPipelineHealth() {
    return this.dashboardService.getPipelineHealth();
  }
}
