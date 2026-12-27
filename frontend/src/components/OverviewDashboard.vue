<script setup>
import { computed } from 'vue';
import SimpleChart from './SimpleChart.vue';
import { formatCompactMoney, formatMoney, formatNumber } from '../services/api';

const props = defineProps({
  data: { type: Object, required: true },
});

const avgTicket = computed(() => {
  const count = Number(props.data.kpis?.total_transactions || 0);
  const vol = Number(props.data.kpis?.total_volume_usd || 0);
  return count > 0 ? vol / count : 0;
});

const depositRatio = computed(() => {
  const dep = Number(props.data.kpis?.total_deposits_usd || 0);
  const wdr = Number(props.data.kpis?.total_withdrawals_usd || 0);
  return wdr > 0 ? (dep / wdr).toFixed(1) : '—';
});

const accountsPerCustomer = computed(() => {
  const cust = Number(props.data.kpis?.total_customers || 0);
  const acct = Number(props.data.kpis?.total_accounts || 0);
  return cust > 0 ? (acct / cust).toFixed(2) : '0';
});

// Two restrained colors: primary navy for deposits, muted slate for withdrawals
const monthlyChartData = computed(() => ({
  labels: (props.data.monthlyTrend || []).map((row) => row.year_month),
  datasets: [
    {
      label: 'Deposits',
      data: (props.data.monthlyTrend || []).map((row) => row.total_deposits_usd),
      backgroundColor: '#1e3a5f',
      borderRadius: 4,
      maxBarThickness: 36,
    },
    {
      label: 'Withdrawals',
      data: (props.data.monthlyTrend || []).map((row) => row.total_withdrawals_usd),
      backgroundColor: '#cbd5e1',
      borderRadius: 4,
      maxBarThickness: 36,
    },
  ],
}));

const monthlyChartOptions = {
  scales: {
    x: { grid: { display: false }, border: { color: '#e5e7eb' } },
    y: {
      grid: { color: '#f3f4f6' },
      border: { display: false },
      ticks: { callback: (val) => formatCompactMoney(val) },
    },
  },
  plugins: {
    tooltip: {
      callbacks: { label: (ctx) => ` ${ctx.dataset.label}: ${formatMoney(ctx.raw)}` },
    },
  },
};

// Horizontal bar beats doughnut for comparing exact transaction type volumes (Stephen Few)
const typeBarData = computed(() => ({
  labels: (props.data.byType || []).map((row) => row.transaction_type_name),
  datasets: [
    {
      label: 'Volume (USD)',
      data: (props.data.byType || []).map((row) => row.total_volume_usd),
      backgroundColor: '#1e3a5f',
      borderRadius: 4,
      maxBarThickness: 26,
    },
  ],
}));

const typeBarOptions = {
  indexAxis: 'y',
  plugins: {
    legend: { display: false },
    tooltip: {
      callbacks: { label: (ctx) => ` ${formatMoney(ctx.raw)}` },
    },
  },
  scales: {
    x: {
      grid: { color: '#f3f4f6' },
      border: { display: false },
      ticks: { callback: (val) => formatCompactMoney(val) },
    },
    y: { grid: { display: false }, border: { color: '#e5e7eb' } },
  },
};

const maxTypeVolume = computed(() =>
  Math.max(...(props.data.byType || []).map((r) => Number(r.total_volume_usd || 0)), 1),
);
</script>

<template>
  <div>
    <!-- Level 1: Unified KPI Strip (Number + Context, zero decorative icons) -->
    <section class="kpi-strip" aria-label="Key Performance Indicators">
      <div class="kpi-item">
        <div class="kpi-label">Total Transaction Volume</div>
        <div class="kpi-value">{{ formatMoney(data.kpis?.total_volume_usd) }}</div>
        <div class="kpi-context">
          <strong>{{ formatNumber(data.kpis?.total_transactions) }}</strong> transactions · Avg
          <strong>{{ formatMoney(avgTicket) }}</strong>
        </div>
      </div>

      <div class="kpi-item">
        <div class="kpi-label">Total Deposits</div>
        <div class="kpi-value">{{ formatMoney(data.kpis?.total_deposits_usd) }}</div>
        <div class="kpi-context">
          <strong>{{ depositRatio }}x</strong> withdrawal volume
        </div>
      </div>

      <div class="kpi-item">
        <div class="kpi-label">Net Deposit Cashflow</div>
        <div class="kpi-value">{{ formatMoney(data.kpis?.net_cashflow_usd) }}</div>
        <div class="kpi-context">
          Withdrawals: <strong>{{ formatMoney(data.kpis?.total_withdrawals_usd) }}</strong>
        </div>
      </div>

      <div class="kpi-item">
        <div class="kpi-label">Active Customers</div>
        <div class="kpi-value">{{ formatNumber(data.kpis?.total_customers) }}</div>
        <div class="kpi-context">
          <strong>{{ formatNumber(data.kpis?.total_accounts) }}</strong> accounts ({{ accountsPerCustomer }}/cust) ·
          <strong>{{ formatNumber(data.kpis?.total_branches) }}</strong> branches
        </div>
      </div>
    </section>

    <!-- Level 2: Primary Trend + Ranked Comparison -->
    <div class="grid-2">
      <section class="panel">
        <div class="panel-header">
          <div>
            <h2 class="panel-title">Monthly Deposits vs. Withdrawals</h2>
            <p class="panel-subtitle">USD normalized cashflow by month</p>
          </div>
        </div>
        <SimpleChart type="bar" :data="monthlyChartData" :options="monthlyChartOptions" />
      </section>

      <section class="panel">
        <div class="panel-header">
          <div>
            <h2 class="panel-title">Volume by Transaction Type</h2>
            <p class="panel-subtitle">Ranked by total USD volume</p>
          </div>
        </div>
        <SimpleChart type="bar" :data="typeBarData" :options="typeBarOptions" />
      </section>
    </div>

    <!-- Level 3: Supporting Detail Table -->
    <section class="panel">
      <div class="panel-header">
        <div>
          <h2 class="panel-title">Transaction Type Summary</h2>
          <p class="panel-subtitle">Source: dw.vw_transaction_volume_by_type</p>
        </div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Type</th>
              <th>Direction</th>
              <th class="num">Transactions</th>
              <th class="num">Share</th>
              <th class="num">Avg Amount</th>
              <th class="num">Total Volume (USD)</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="row in data.byType" :key="row.transaction_type_code">
              <td class="primary">{{ row.transaction_type_name }}</td>
              <td class="muted" style="text-transform: capitalize">{{ row.cashflow_direction }}</td>
              <td class="num">{{ formatNumber(row.transaction_count) }}</td>
              <td class="num">{{ row.pct_of_transactions }}%</td>
              <td class="num">{{ formatMoney(row.avg_transaction_usd) }}</td>
              <td class="num primary">
                <div class="bar-cell">
                  <div class="bar-track">
                    <div
                      class="bar-fill"
                      :style="{ width: `${(row.total_volume_usd / maxTypeVolume) * 100}%` }"
                    />
                  </div>
                  <span>{{ formatMoney(row.total_volume_usd) }}</span>
                </div>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </section>
  </div>
</template>
