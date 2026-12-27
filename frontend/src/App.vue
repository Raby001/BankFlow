<script setup>
import { computed, onMounted, ref } from 'vue';
import { api } from './services/api';
import OverviewDashboard from './components/OverviewDashboard.vue';
import BranchCustomerDashboard from './components/BranchCustomerDashboard.vue';
import PipelineHealthDashboard from './components/PipelineHealthDashboard.vue';

const activeTab = ref('overview');
const loading = ref(true);
const error = ref('');
const lastUpdated = ref('');

const overviewData = ref({});
const branchCustomerData = ref({});
const pipelineData = ref({});

const PAGES = {
  overview: {
    title: 'Executive Overview',
    desc: 'Core transaction volume, cashflow balance, and portfolio scale from bankflow_dw.',
  },
  branches: {
    title: 'Branches & Customers',
    desc: 'Branch rankings, account activity segmentation, and highest-volume customers.',
  },
  pipeline: {
    title: 'Pipeline & Data Quality',
    desc: 'Record conservation across Bronze, Silver, Quarantine, and PostgreSQL Data Warehouse.',
  },
};

const page = computed(() => PAGES[activeTab.value]);

async function loadAll() {
  loading.value = true;
  error.value = '';
  try {
    const [overview, branchCustomer, pipeline] = await Promise.all([
      api.getOverview(),
      api.getBranchesAndCustomers(),
      api.getPipelineHealth(),
    ]);
    overviewData.value = overview;
    branchCustomerData.value = branchCustomer;
    pipelineData.value = pipeline;
    lastUpdated.value = new Date().toLocaleTimeString();
  } catch (err) {
    error.value = err.message || 'Failed to load data from NestJS API.';
  } finally {
    loading.value = false;
  }
}

onMounted(loadAll);
</script>

<template>
  <div>
    <header class="header">
      <div class="header-inner">
        <div class="header-left">
          <div class="brand">BankFlow<span>Analytics</span></div>
          <nav class="nav-tabs" aria-label="Dashboard sections">
            <button
              class="tab-btn"
              :class="{ active: activeTab === 'overview' }"
              @click="activeTab = 'overview'"
            >
              Overview
            </button>
            <button
              class="tab-btn"
              :class="{ active: activeTab === 'branches' }"
              @click="activeTab = 'branches'"
            >
              Branches &amp; Customers
            </button>
            <button
              class="tab-btn"
              :class="{ active: activeTab === 'pipeline' }"
              @click="activeTab = 'pipeline'"
            >
              Pipeline &amp; Quality
            </button>
          </nav>
        </div>

        <div class="header-right">
          <span v-if="lastUpdated" class="meta-text">Updated {{ lastUpdated }}</span>
          <button class="refresh-btn" :disabled="loading" @click="loadAll">
            {{ loading ? 'Refreshing...' : 'Refresh' }}
          </button>
        </div>
      </div>
    </header>

    <main class="container">
      <div class="page-intro">
        <h1 class="page-title">{{ page.title }}</h1>
        <p class="page-desc">{{ page.desc }}</p>
      </div>

      <div v-if="error" class="state-box error">{{ error }}</div>
      <div v-else-if="loading" class="state-box">Loading warehouse metrics...</div>

      <template v-else>
        <OverviewDashboard v-if="activeTab === 'overview'" :data="overviewData" />
        <BranchCustomerDashboard v-else-if="activeTab === 'branches'" :data="branchCustomerData" />
        <PipelineHealthDashboard v-else :data="pipelineData" />
      </template>
    </main>

    <footer class="footer-bar">
      <span>BankFlow Data Warehouse (PostgreSQL · Synthetic Data)</span>
      <div class="footer-links">
        <a href="http://localhost:8085" target="_blank" rel="noreferrer">Airflow</a>
        <a href="http://localhost:9101" target="_blank" rel="noreferrer">MinIO</a>
        <a href="http://localhost:8082" target="_blank" rel="noreferrer">Spark</a>
      </div>
    </footer>
  </div>
</template>
