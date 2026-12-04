// Renders chart specs produced by the Spark jobs with Chart.js
const PALETTE = ["#2563eb", "#f59e0b", "#10b981", "#ef4444", "#8b5cf6", "#06b6d4", "#ec4899", "#84cc16", "#64748b"];
function renderChart(canvas, spec) {
  const type = spec.type === "scatter" ? "scatter" : spec.type;
  const datasets = (spec.series || []).map((s, i) => ({
    label: s.name, data: s.data,
    backgroundColor: type === "line" ? PALETTE[i % PALETTE.length] + "22" : PALETTE[i % PALETTE.length] + (type === "scatter" ? "aa" : "cc"),
    borderColor: PALETTE[i % PALETTE.length], borderWidth: type === "bar" ? 0 : 2,
    pointRadius: type === "scatter" ? 3 : (spec.labels && spec.labels.length > 40 ? 0 : 3),
    borderDash: s.dash ? [6, 4] : undefined, tension: 0.2, fill: false,
  }));
  return new Chart(canvas, {
    type, data: { labels: spec.labels, datasets },
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      plugins: { legend: { display: datasets.length > 1 }, title: { display: false } },
      scales: { x: { title: { display: !!spec.xlabel, text: spec.xlabel } },
                y: { beginAtZero: type !== "scatter", title: { display: !!spec.ylabel, text: spec.ylabel } } },
    },
  });
}
document.addEventListener("DOMContentLoaded", () => {
  document.querySelectorAll("canvas[data-spec]").forEach(c => renderChart(c, JSON.parse(c.dataset.spec)));
});
