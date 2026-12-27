<script setup>
import { onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { Chart, registerables } from 'chart.js';

Chart.register(...registerables);

const props = defineProps({
  type: { type: String, required: true }, // 'bar' or 'line'
  data: { type: Object, required: true },
  options: { type: Object, default: () => ({}) },
});

const canvasRef = ref(null);
let chartInstance = null;

function buildOptions() {
  return {
    responsive: true,
    maintainAspectRatio: false,
    interaction: { mode: 'index', intersect: false },
    plugins: {
      legend: {
        position: 'top',
        align: 'end',
        labels: {
          boxWidth: 10,
          boxHeight: 10,
          padding: 14,
          color: '#4b5563',
          font: { family: 'Inter, sans-serif', size: 12, weight: 500 },
        },
      },
      tooltip: {
        backgroundColor: '#111827',
        titleColor: '#f9fafb',
        bodyColor: '#e5e7eb',
        padding: 10,
        cornerRadius: 6,
      },
      ...(props.options.plugins || {}),
    },
    scales: {
      x: {
        grid: { display: false },
        border: { color: '#e5e7eb' },
        ticks: { color: '#6b7280', font: { family: 'Inter, sans-serif', size: 11 } },
      },
      y: {
        grid: { color: '#f3f4f6' },
        border: { display: false },
        ticks: { color: '#6b7280', font: { family: 'Inter, sans-serif', size: 11 } },
      },
      ...(props.options.scales || {}),
    },
    ...props.options,
  };
}

function renderChart() {
  if (!canvasRef.value) return;
  if (chartInstance) chartInstance.destroy();
  chartInstance = new Chart(canvasRef.value, {
    type: props.type,
    data: props.data,
    options: buildOptions(),
  });
}

onMounted(renderChart);
watch(() => [props.type, props.data, props.options], renderChart, { deep: true });
onBeforeUnmount(() => {
  if (chartInstance) chartInstance.destroy();
});
</script>

<template>
  <div class="chart-box">
    <canvas ref="canvasRef" />
  </div>
</template>
