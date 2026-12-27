<script setup>
import { computed, ref } from 'vue';
import SimpleChart from './SimpleChart.vue';
import { formatCompactMoney, formatMoney, formatNumber } from '../services/api';

const props = defineProps({
  data: { type: Object, required: true },
});

const branchQuery = ref('');

const filteredBranches = computed(() => {
  const q = branchQuery.value.trim().toLowerCase();
  if (!q) return props.data.branches || [];
  return (props.data.branches || []).filter(
    (b) =>
      b.branch_name.toLowerCase().includes(q) ||
      b.region.toLowerCase().includes(q) ||
      b.state.toLowerCase().includes(q),
  );
});

const topBranch = computed(() => (props.data.branches || [])[0] || null);

const avgBranchVolume = computed(() => {
  const list = props.data.branches || [];
  if (!list.length) return 0;
  const total = list.reduce((sum, b) => sum + Number(b.total_volume_usd || 0), 0);
  return total / list.length;
});

const highActivityAccounts = computed(() => {
  const high = (props.data.activityTiers || []).find((t) => t.activity_tier === 'high');
  return high ? high.account_count : 0;
});

const totalTrackedAccounts = computed(() =>
  (props.data.activityTiers || []).reduce((sum, t) => sum + Number(t.account_count || 0), 0),
);

const maxBranchVolume = computed(() =>
  Math.max(...(props.data.branches || []).map((b) => Number(b.total_volume_usd || 0)), 1),
);

const maxCustomerVolume = computed(() =>
  Math.max(...(props.data.topCustomers || []).map((c) => Number(c.total_volume_usd || 0)), 1),
);

const branchChartData = computed(() => ({
  labels: (props.data.branches || []).slice(0, 8).map((b) => `${b.branch_id} (${b.state})`),
  datasets: [
    {
      label: 'Volume (USD)',
      data: (props.data.branches || []).slice(0, 8).map((b) => b.total_volume_usd),
      backgroundColor: '#1e3a5f',
      borderRadius: 4,
      maxBarThickness: 22,
    },
  ],
}));

const branchChartOptions = {
  indexAxis: 'y',
  plugins: {
    legend: { display: false },
    tooltip: { callbacks: { label: (ctx) => ` ${formatMoney(ctx.raw)}` } },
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

const tierChartData = computed(() => ({
  labels: (props.data.activityTiers || []).map(
    (t) => t.activity_tier.charAt(0).toUpperCase() + t.activity_tier.slice(1),
  ),
  datasets: [
    {
      label: 'Accounts',
      data: (props.data.activityTiers || []).map((t) => t.account_count),
      backgroundColor: '#475569',
      borderRadius: 4,
      maxBarThickness: 36,
    },
  ],
}));

const tierChartOptions = {
  plugins: {
    legend: { display: false },
    tooltip: { callbacks: { label: (ctx) => ` ${formatNumber(ctx.raw)} accounts` } },
  },
};
</script>

<template>
  <div>
    <!-- Level 1: Branch & Customer KPI Strip -->
    <section class="kpi-strip">
      <div class="kpi-item">
        <div class="kpi-label">Top Performing Branch</div>
        <div class="kpi-value">{{ topBranch ? formatMoney(topBranch.total_volume_usd) : '—' }}</div>
        <div class="kpi-context">
          <strong>{{ topBranch?.branch_id }}</strong> · {{ topBranch?.region }} ({{ topBranch?.state }})
        </div>
      </div>

      <div class="kpi-item">
        <div class="kpi-label">Average Volume per Branch</div>
        <div class="kpi-value">{{ formatMoney(avgBranchVolume) }}</div>
        <div class="kpi-context">
          Across <strong>{{ (data.branches || []).length }}</strong> active branches
        </div>
      </div>

      <div class="kpi-item">
        <div class="kpi-label">High-Activity Accounts</div>
        <div class="kpi-value">{{ formatNumber(highActivityAccounts) }}</div>
        <div class="kpi-context">
          <strong>{{ totalTrackedAccounts ? ((highActivityAccounts / totalTrackedAccounts) * 100).toFixed(1) : 0 }}%</strong>
          of {{ formatNumber(totalTrackedAccounts) }} total accounts
        </div>
      </div>

      <div class="kpi-item">
        <div class="kpi-label">Top Customer Volume</div>
        <div class="kpi-value">
          {{ data.topCustomers?.[0] ? formatMoney(data.topCustomers[0].total_volume_usd) : '—' }}
        </div>
        <div class="kpi-context">
          <strong>{{ data.topCustomers?.[0]?.full_name || '—' }}</strong>
        </div>
      </div>
    </section>

    <!-- Level 2: Visual Comparisons -->
    <div class="grid-2">
      <section class="panel">
        <div class="panel-header">
          <div>
            <h2 class="panel-title">Top 8 Branches by Volume</h2>
            <p class="panel-subtitle">Ranked USD transaction volume</p>
          </div>
        </div>
        <SimpleChart type="bar" :data="branchChartData" :options="branchChartOptions" />
      </section>

      <section class="panel">
        <div class="panel-header">
          <div>
            <h2 class="panel-title">Accounts by Activity Tier</h2>
            <p class="panel-subtitle">High (10+), Medium (3–9), Low (1–2), Dormant (0)</p>
          </div>
        </div>
        <SimpleChart type="bar" :data="tierChartData" :options="tierChartOptions" />
      </section>
    </div>

    <!-- Level 3: Branch Detail Table -->
    <section class="panel">
      <div class="panel-header">
        <div>
          <h2 class="panel-title">Branch Performance</h2>
          <p class="panel-subtitle">Source: dw.gold_branch_performance</p>
        </div>
        <input
          v-model="branchQuery"
          class="search-input"
          type="text"
          placeholder="Filter branch, region, state..."
        />
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Rank</th>
              <th>Branch</th>
              <th>Region</th>
              <th class="num">Accounts</th>
              <th class="num">Transactions</th>
              <th class="num">Deposits</th>
              <th class="num">Withdrawals</th>
              <th class="num">Total Volume (USD)</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="b in filteredBranches" :key="b.branch_id">
              <td class="muted">#{{ b.volume_rank }}</td>
              <td>
                <div class="primary">{{ b.branch_name }}</div>
                <div class="sub-cell">{{ b.city }}, {{ b.state }}</div>
              </td>
              <td class="muted">{{ b.region }}</td>
              <td class="num">{{ formatNumber(b.total_accounts) }}</td>
              <td class="num">{{ formatNumber(b.transaction_count) }}</td>
              <td class="num">{{ formatMoney(b.total_deposits_usd) }}</td>
              <td class="num">{{ formatMoney(b.total_withdrawals_usd) }}</td>
              <td class="num primary">
                <div class="bar-cell">
                  <div class="bar-track">
                    <div
                      class="bar-fill"
                      :style="{ width: `${(b.total_volume_usd / maxBranchVolume) * 100}%` }"
                    />
                  </div>
                  <span>{{ formatMoney(b.total_volume_usd) }}</span>
                </div>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </section>

    <!-- Level 3: Top Customers Table -->
    <section class="panel">
      <div class="panel-header">
        <div>
          <h2 class="panel-title">Top 10 Customers</h2>
          <p class="panel-subtitle">Source: dw.gold_customer_activity</p>
        </div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Customer</th>
              <th>Segment</th>
              <th>State</th>
              <th class="num">Accounts</th>
              <th class="num">Transactions</th>
              <th class="num">Total Volume (USD)</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="c in data.topCustomers" :key="c.customer_id">
              <td>
                <div class="primary">{{ c.full_name }}</div>
                <div class="sub-cell mono">{{ c.customer_id }}</div>
              </td>
              <td class="muted" style="text-transform: capitalize">{{ c.customer_segment }}</td>
              <td class="muted">{{ c.state }}</td>
              <td class="num">{{ formatNumber(c.account_count) }}</td>
              <td class="num">{{ formatNumber(c.transaction_count) }}</td>
              <td class="num primary">
                <div class="bar-cell">
                  <div class="bar-track">
                    <div
                      class="bar-fill"
                      :style="{ width: `${(c.total_volume_usd / maxCustomerVolume) * 100}%` }"
                    />
                  </div>
                  <span>{{ formatMoney(c.total_volume_usd) }}</span>
                </div>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </section>
  </div>
</template>
