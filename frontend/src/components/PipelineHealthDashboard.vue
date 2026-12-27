<script setup>
import { computed } from 'vue';
import { formatNumber } from '../services/api';

const props = defineProps({
  data: { type: Object, required: true },
});

const totals = computed(() => {
  const rows = props.data.reconciliation || [];
  const bronze = rows.reduce((s, r) => s + Number(r.bronze_row_count || 0), 0);
  const silver = rows.reduce((s, r) => s + Number(r.silver_row_count || 0), 0);
  const quarantine = rows.reduce((s, r) => s + Number(r.quarantine_row_count || 0), 0);
  const warehouse = rows.reduce((s, r) => s + Number(r.warehouse_row_count || 0), 0);
  const passRate = bronze > 0 ? ((silver / bronze) * 100).toFixed(1) : '100.0';
  const rejectRate = bronze > 0 ? ((quarantine / bronze) * 100).toFixed(1) : '0.0';
  return { bronze, silver, quarantine, warehouse, passRate, rejectRate };
});

function formatTimestamp(ts) {
  if (!ts) return '—';
  return new Date(ts).toLocaleString();
}

function statusClass(status) {
  if (status === 'success' || status === 'matched') return 'ok';
  if (status === 'variance_explained') return 'warn';
  if (status === 'failed' || status === 'mismatch') return 'err';
  return 'neutral';
}

function formatBreakdown(breakdown) {
  if (!breakdown || typeof breakdown !== 'object') return 'None';
  const parts = Object.entries(breakdown)
    .sort((a, b) => b[1] - a[1])
    .map(([reason, count]) => `${reason} (${count})`);
  return parts.length ? parts.join(', ') : 'None';
}
</script>

<template>
  <div>
    <!-- Level 1: Medallion Conservation KPI Strip -->
    <section class="kpi-strip">
      <div class="kpi-item">
        <div class="kpi-label">Bronze Extracted</div>
        <div class="kpi-value">{{ formatNumber(totals.bronze) }}</div>
        <div class="kpi-context">Raw immutable records</div>
      </div>

      <div class="kpi-item">
        <div class="kpi-label">Silver Validated</div>
        <div class="kpi-value">{{ formatNumber(totals.silver) }}</div>
        <div class="kpi-context"><strong>{{ totals.passRate }}%</strong> data quality pass rate</div>
      </div>

      <div class="kpi-item">
        <div class="kpi-label">Quarantined Records</div>
        <div class="kpi-value">{{ formatNumber(totals.quarantine) }}</div>
        <div class="kpi-context"><strong>{{ totals.rejectRate }}%</strong> isolated for review</div>
      </div>

      <div class="kpi-item">
        <div class="kpi-label">Warehouse Loaded</div>
        <div class="kpi-value">{{ formatNumber(totals.warehouse) }}</div>
        <div class="kpi-context">
          Exact match with Silver (<strong>{{ totals.silver === totals.warehouse ? 'Verified' : 'Check' }}</strong>)
        </div>
      </div>
    </section>

    <!-- Level 2: Entity Reconciliation Table -->
    <section class="panel">
      <div class="panel-header">
        <div>
          <h2 class="panel-title">Entity Reconciliation</h2>
          <p class="panel-subtitle">
            Latest run <span class="mono">{{ data.latestRunId || 'N/A' }}</span> · Verifies Bronze = Silver + Quarantine
          </p>
        </div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Entity</th>
              <th class="num">Bronze</th>
              <th class="num">Silver</th>
              <th class="num">Quarantine</th>
              <th class="num">Warehouse</th>
              <th>Status</th>
              <th>Quarantine Reasons</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="row in data.reconciliation" :key="row.entity_name">
              <td class="primary" style="text-transform: capitalize">{{ row.entity_name }}</td>
              <td class="num">{{ formatNumber(row.bronze_row_count) }}</td>
              <td class="num">{{ formatNumber(row.silver_row_count) }}</td>
              <td class="num">{{ formatNumber(row.quarantine_row_count) }}</td>
              <td class="num primary">{{ formatNumber(row.warehouse_row_count) }}</td>
              <td>
                <span class="status" :class="statusClass(row.reconciliation_status)">
                  {{ row.reconciliation_status.replace('_', ' ') }}
                </span>
              </td>
              <td class="reason-text">{{ formatBreakdown(row.quarantine_breakdown) }}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </section>

    <!-- Level 3: Pipeline Execution History -->
    <section class="panel">
      <div class="panel-header">
        <div>
          <h2 class="panel-title">Pipeline Execution History</h2>
          <p class="panel-subtitle">Source: audit.pipeline_runs</p>
        </div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Run ID</th>
              <th>Status</th>
              <th>Finished At</th>
              <th class="num">Duration</th>
              <th class="num">Extracted</th>
              <th class="num">Processed</th>
              <th class="num">Rejected</th>
              <th class="num">Loaded</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="run in data.runs" :key="run.run_id">
              <td class="mono">{{ run.run_id }}</td>
              <td><span class="status" :class="statusClass(run.status)">{{ run.status }}</span></td>
              <td class="muted">{{ formatTimestamp(run.finished_at) }}</td>
              <td class="num">{{ run.duration_seconds }}s</td>
              <td class="num">{{ formatNumber(run.records_extracted) }}</td>
              <td class="num">{{ formatNumber(run.records_processed) }}</td>
              <td class="num">{{ formatNumber(run.records_rejected) }}</td>
              <td class="num primary">{{ formatNumber(run.records_loaded) }}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </section>
  </div>
</template>
