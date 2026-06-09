const socket = io();
const gridEl = document.querySelector("#grid");
const statusEl = document.querySelector("#status");
const logEl = document.querySelector("#log");
const statsEls = {
  total: document.querySelector("#stat-total"),
  active: document.querySelector("#stat-active"),
  fill_percent: document.querySelector("#stat-fill"),
  entropy: document.querySelector("#stat-entropy"),
};
let cells = [];

function createGrid(rows, cols) {
  gridEl.innerHTML = "";
  cells = Array.from({ length: rows }, () => Array(cols));
  for (let row = 0; row < rows; row += 1) {
    for (let col = 0; col < cols; col += 1) {
      const cell = document.createElement("button");
      cell.className = "cell";
      cell.addEventListener("click", () => socket.emit("toggle_cell", { row, col }));
      cells[row][col] = cell;
      gridEl.appendChild(cell);
    }
  }
}

function renderStats(stats) {
  statsEls.total.textContent = stats.total;
  statsEls.active.textContent = stats.active;
  statsEls.fill_percent.textContent = `${stats.fill_percent}%`;
  statsEls.entropy.textContent = stats.entropy;
}

function applyCell(row, col, state) {
  const cell = cells[row]?.[col];
  if (cell) cell.classList.toggle("active", Boolean(state));
}

socket.on("connect", () => { statusEl.textContent = "Підключено"; });
socket.on("disconnect", () => { statusEl.textContent = "Відключено"; });
socket.on("state_init", (payload) => {
  createGrid(payload.rows, payload.cols);
  payload.active.forEach(({ row, col }) => applyCell(row, col, 1));
  renderStats(payload.stats);
  logEl.textContent = "Стан і кешована статистика отримані.";
});
socket.on("cell_updated", ({ row, col, state }) => applyCell(row, col, state));
socket.on("stats_updated", renderStats);
socket.on("server_error", ({ message }) => { logEl.textContent = message; });

const exportBtn = document.querySelector("#export-btn");
const taskStateEl = document.querySelector("#task-state");
const downloadEl = document.querySelector("#download-link");

async function pollTask(taskId) {
  const response = await fetch(`/api/tasks/${taskId}`).then((r) => r.json());
  taskStateEl.textContent = response.state;
  if (response.meta?.step) logEl.textContent = response.meta.step;

  if (["PENDING", "STARTED", "RETRY"].includes(response.state)) {
    setTimeout(() => pollTask(taskId), 1000);
  }
  if (response.state === "SUCCESS") {
    downloadEl.href = response.result.download_url;
    downloadEl.hidden = false;
    exportBtn.disabled = false;
    logEl.textContent = "Експорт готовий.";
  }
  if (response.state === "FAILURE") {
    exportBtn.disabled = false;
    logEl.textContent = response.error || "Помилка виконання задачі.";
  }
}

exportBtn.addEventListener("click", async () => {
  exportBtn.disabled = true;
  downloadEl.hidden = true;
  const response = await fetch("/api/exports", { method: "POST" }).then((r) => r.json());
  taskStateEl.textContent = "PENDING";
  logEl.textContent = `Задачу поставлено в чергу: ${response.task_id}`;
  pollTask(response.task_id);
});
