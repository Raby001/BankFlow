/**
 * Simple API helper & number formatters for the BankFlow Dashboard.
 */
async function getJson(path) {
  const response = await fetch(path);
  if (!response.ok) {
    throw new Error(`API error ${response.status} on ${path}`);
  }
  return response.json();
}

export const api = {
  getOverview: () => getJson('/api/dashboard/overview'),
  getBranchesAndCustomers: () => getJson('/api/dashboard/branches-customers'),
  getPipelineHealth: () => getJson('/api/dashboard/pipeline'),
};

export function formatMoney(value) {
  return new Intl.NumberFormat('en-US', {
    style: 'currency',
    currency: 'USD',
    maximumFractionDigits: 2,
  }).format(Number(value || 0));
}

export function formatCompactMoney(value) {
  const num = Number(value || 0);
  if (Math.abs(num) >= 1_000_000) return `$${(num / 1_000_000).toFixed(2)}M`;
  if (Math.abs(num) >= 1_000) return `$${(num / 1_000).toFixed(1)}K`;
  return `$${num.toFixed(0)}`;
}

export function formatNumber(value) {
  return new Intl.NumberFormat('en-US').format(Number(value || 0));
}
