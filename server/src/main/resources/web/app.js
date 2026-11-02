"use strict";

const fileInput = document.querySelector("#file-input");
const selectedList = document.querySelector("#selected-files");
const dropZone = document.querySelector("#drop-zone");
let selectedFiles = [];
let toastTimer;

function notify(message) {
  const toast = document.querySelector("#toast");
  toast.textContent = message;
  toast.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { toast.hidden = true; }, 5000);
}

function formatBytes(bytes) {
  if (bytes === 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB"];
  const index = Math.min(3, Math.floor(Math.log(bytes) / Math.log(1024)));
  return `${(bytes / 1024 ** index).toLocaleString("vi-VN", { maximumFractionDigits: 1 })} ${units[index]}`;
}

function renderSelectedFiles() {
  selectedList.replaceChildren();
  selectedFiles.forEach((file, index) => {
    const item = document.createElement("li");
    const name = document.createElement("span");
    name.className = "selected-file-name";
    name.textContent = file.name;
    const detail = document.createElement("small");
    detail.textContent = `${formatBytes(file.size)} · Đã chọn trên máy, chưa gửi`;
    name.append(detail);
    const remove = document.createElement("button");
    remove.className = "remove-file";
    remove.type = "button";
    remove.textContent = "×";
    remove.setAttribute("aria-label", `Bỏ chọn ${file.name}`);
    remove.addEventListener("click", () => {
      selectedFiles.splice(index, 1);
      renderSelectedFiles();
    });
    item.append(name, remove);
    selectedList.append(item);
  });
}

function selectFiles(files) {
  let added = 0;
  for (const file of files) {
    if (file.size > 1_073_741_824) {
      notify(`Không nhận “${file.name}”: file vượt giới hạn 1 GiB.`);
      continue;
    }
    if (selectedFiles.some(existing => existing.name === file.name
        && existing.size === file.size && existing.lastModified === file.lastModified)) continue;
    selectedFiles.push(file);
    added++;
  }
  renderSelectedFiles();
  if (added) notify(`Đã chọn ${added} file. Các file vẫn chưa được gửi lên node.`);
}

document.querySelector("#choose-file").addEventListener("click", () => fileInput.click());
document.querySelector("#add-file").addEventListener("click", () => fileInput.click());
fileInput.addEventListener("change", () => {
  selectFiles(fileInput.files);
  fileInput.value = "";
});
for (const eventName of ["dragenter", "dragover"]) {
  dropZone.addEventListener(eventName, event => {
    event.preventDefault();
    dropZone.classList.add("dragging");
  });
}
dropZone.addEventListener("dragleave", () => dropZone.classList.remove("dragging"));
dropZone.addEventListener("drop", event => {
  event.preventDefault();
  dropZone.classList.remove("dragging");
  selectFiles(event.dataTransfer.files);
});
// Dropping outside the selection area must not navigate away from the application.
window.addEventListener("dragover", event => event.preventDefault());
window.addEventListener("drop", event => event.preventDefault());

document.querySelector("#download-form").addEventListener("submit", async event => {
  event.preventDefault();
  const input = document.querySelector("#file-id");
  const feedback = document.querySelector("#id-feedback");
  const fileId = input.value.trim();
  const valid = /^[0-9a-f]{64}$/.test(fileId);
  input.setAttribute("aria-invalid", String(!valid));
  feedback.classList.toggle("error", !valid);
  if (!valid) {
    feedback.textContent = "Cần đúng 64 ký tự hex thường: 0–9 và a–f.";
    return;
  }
  const button = event.currentTarget.querySelector("button[type=submit]");
  button.disabled = true;
  feedback.textContent = "Đang gửi yêu cầu tải…";
  try {
    const job = await requestJob("/api/downloads", { method: "POST", body: JSON.stringify({ fileId }) });
    watchJob(job);
    feedback.textContent = "Đã nhận tác vụ. Xem tiến độ trong mục Tác vụ.";
    location.hash = "jobs";
  } catch (error) {
    feedback.classList.add("error");
    feedback.textContent = error.message;
  } finally {
    button.disabled = false;
  }
});
document.querySelector("#file-id").addEventListener("input", event => {
  event.target.removeAttribute("aria-invalid");
  document.querySelector("#id-feedback").textContent = "";
});

function showView() {
  const views = { files: "File của tôi", jobs: "Tác vụ", peers: "Mạng ngang hàng" };
  const requested = location.hash.slice(1);
  const active = Object.hasOwn(views, requested) ? requested : "files";
  for (const name of Object.keys(views)) {
    document.querySelector(`#view-${name}`).hidden = name !== active;
    const link = document.querySelector(`.nav-item[href="#${name}"]`);
    link.classList.toggle("active", name === active);
    if (name === active) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  document.querySelector("#breadcrumb-current").textContent = views[active];
  document.title = `KadShare · ${views[active]}`;
}
window.addEventListener("hashchange", showView);
showView();

const jobStates = {
  QUEUED: "Đang chờ", CHECKING_LOCAL: "Kiểm tra bản local", LOOKUP: "Đang tìm nguồn",
  MANIFEST: "Đang lấy thông tin file", DOWNLOADING: "Đang tải", VERIFYING: "Đang xác minh",
  COMPLETE: "Hoàn tất", FAILED: "Tải thất bại", CANCEL_REQUESTED: "Đang dừng và dọn dữ liệu",
  CANCELLED: "Đã hủy", WAITING_USER: "Chờ tiếp tục", INVALID_MANIFEST: "Thông tin file không hợp lệ",
  INTEGRITY_FAILED: "Nội dung không khớp File ID"
};
const terminalStates = new Set(["COMPLETE", "FAILED", "CANCELLED", "WAITING_USER", "INVALID_MANIFEST", "INTEGRITY_FAILED"]);
const jobs = new Map();
const cards = new Map();
const polls = new Map();
const revisions = new Map();
const busyJobs = new Set();
const successors = new Map();
const requests = new Set();
const savedJobsKey = "kadshare.downloadJobs";
let leaving = false;

function errorText(code) {
  const messages = {
    NO_PROVIDER: "Chưa tìm thấy nguồn cung cấp file. Bạn có thể thử tiếp tục sau.",
    DHT_UNAVAILABLE: "Node chưa sẵn sàng tìm nguồn trên mạng. Hãy thử lại sau.",
    STORAGE_FULL: "Ổ đĩa của node không còn đủ dung lượng.",
    FILE_BUSY: "File đang được sử dụng. Hãy thử lại sau.",
    INVALID_TRANSFER_STATE: "Tác vụ chưa thể thực hiện thao tác này.",
    INVALID_MANIFEST: "Thông tin file không hợp lệ; cần kiểm tra nguồn trước khi tải lại.",
    HASH_MISMATCH: "Nội dung không khớp File ID; không thể tiếp tục thông thường.",
    LOOKUP_TIMEOUT: "Hết thời gian tìm nguồn. Bạn có thể thử tiếp tục sau.",
    IO_ERROR: "Không thể hoàn tất thao tác đọc, ghi hoặc truyền dữ liệu.",
    NOT_FOUND: "Node không còn giữ tác vụ này. Hãy tạo yêu cầu tải mới.",
    BAD_REQUEST: "Yêu cầu không hợp lệ.", CANCELLED: "Lượt tải đã dừng; các chunk đúng được giữ lại."
  };
  return messages[code] ?? "Không thể hoàn tất thao tác. Hãy thử lại.";
}

async function requestJob(path, options = {}) {
  const controller = new AbortController();
  requests.add(controller);
  const timeout = setTimeout(() => controller.abort(), 12000);
  try {
    const response = await fetch(path, { ...options, headers: { "Content-Type": "application/json" },
      cache: "no-store", signal: controller.signal });
    const body = await response.json();
    if (!response.ok) {
      const error = new Error(errorText(body.error));
      error.status = response.status;
      throw error;
    }
    if (!body || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(body.jobId)
        || !/^[0-9a-f]{64}$/.test(body.fileId) || !Object.hasOwn(jobStates, body.state)
        || !Number.isSafeInteger(body.verifiedBytes) || body.verifiedBytes < 0
        || !Number.isSafeInteger(body.chunksDone) || body.chunksDone < 0) {
      throw new Error("Phản hồi tiến độ không hợp lệ.");
    }
    return body;
  } catch (error) {
    if (error.status || error.message === "Phản hồi tiến độ không hợp lệ.") throw error;
    throw new Error("Không nhận được phản hồi từ node. Hãy kiểm tra kết nối rồi thử lại.");
  } finally {
    clearTimeout(timeout);
    requests.delete(controller);
  }
}

function rememberJobs() {
  try { localStorage.setItem(savedJobsKey, JSON.stringify([...jobs.keys()].slice(-50))); } catch { }
}

function watchJob(job) {
  revisions.set(job.jobId, (revisions.get(job.jobId) ?? 0) + 1);
  jobs.set(job.jobId, job);
  rememberJobs();
  renderJob(job);
  clearTimeout(polls.get(job.jobId));
  polls.delete(job.jobId);
  if (!terminalStates.has(job.state) && !leaving) {
    polls.set(job.jobId, setTimeout(() => pollJob(job.jobId), 1000));
  }
}

async function pollJob(id) {
  const revision = revisions.get(id) ?? 0;
  try {
    const job = await requestJob(`/api/jobs/${id}`);
    if (revision !== (revisions.get(id) ?? 0) || leaving) return;
    watchJob(job);
  } catch (error) {
    if (revision !== (revisions.get(id) ?? 0) || leaving) return;
    document.querySelector("#jobs-feedback").textContent = error.message;
    if (error.status !== 404) polls.set(id, setTimeout(() => pollJob(id), 3000));
  }
}

async function actOnJob(id, action) {
  if (busyJobs.has(id)) return;
  busyJobs.add(id);
  revisions.set(id, (revisions.get(id) ?? 0) + 1);
  clearTimeout(polls.get(id));
  renderJob(jobs.get(id));
  const feedback = document.querySelector("#jobs-feedback");
  feedback.textContent = "";
  try {
    const next = await requestJob(`/api/jobs/${id}/${action}`, { method: "POST" });
    if (action === "resume") successors.set(id, next.jobId);
    watchJob(next);
  } catch (error) {
    feedback.textContent = error.message;
    const previous = jobs.get(id);
    if (!terminalStates.has(previous.state)) watchJob(previous);
  } finally {
    busyJobs.delete(id);
    renderJob(jobs.get(id));
  }
}

function renderJob(job) {
  document.querySelector("#jobs-empty").hidden = true;
  document.querySelector(".nav-tag").textContent = String(jobs.size);
  let card = cards.get(job.jobId);
  if (!card) {
    const root = document.createElement("article");
    root.className = "panel job-card";
    const header = document.createElement("div");
    header.className = "job-card-heading";
    const title = document.createElement("h2");
    title.textContent = `Tải file · ${job.jobId.slice(0, 8)}`;
    const state = document.createElement("span");
    state.className = "job-state";
    header.append(title, state);
    const file = document.createElement("code");
    file.className = "job-file-id";
    const progress = document.createElement("progress");
    progress.max = 1;
    progress.setAttribute("aria-label", "Tiến độ byte đã xác minh");
    const detail = document.createElement("p");
    detail.className = "job-detail";
    const error = document.createElement("p");
    error.className = "job-error";
    const actions = document.createElement("div");
    actions.className = "job-actions";
    root.append(header, file, progress, detail, error, actions);
    document.querySelector("#job-list").prepend(root);
    card = { root, state, file, progress, detail, error, actions, actionKey: "" };
    cards.set(job.jobId, card);
  }
  card.state.textContent = jobStates[job.state];
  card.root.dataset.state = job.state;
  card.file.textContent = job.fileId;
  if (job.fileSize === null) {
    card.progress.removeAttribute("value");
    card.detail.textContent = "Chưa có thông tin kích thước file.";
  } else {
    card.progress.value = job.fileSize === 0 ? (job.state === "COMPLETE" ? 1 : 0) : job.verifiedBytes / job.fileSize;
    card.detail.textContent = `${formatBytes(job.verifiedBytes)} / ${formatBytes(job.fileSize)} · ${job.chunksDone} / ${job.chunksTotal} chunk đã xác minh`;
  }
  card.error.textContent = job.error ? errorText(job.error.code) : "";
  const actionKey = `${job.state}:${busyJobs.has(job.jobId)}:${successors.get(job.jobId) ?? ""}`;
  if (card.actionKey === actionKey) return;
  card.actionKey = actionKey;
  card.actions.replaceChildren();
  if (job.state === "COMPLETE") {
    const link = document.createElement("a");
    link.className = "button primary small";
    link.href = `/api/files/${job.fileId}/content`;
    link.setAttribute("download", "");
    link.textContent = "Lưu về máy";
    card.actions.append(link);
  } else if (successors.has(job.jobId)) {
    const label = document.createElement("span");
    label.textContent = "Đã tạo lượt tiếp tục mới.";
    card.actions.append(label);
  } else {
    const canResume = ["FAILED", "CANCELLED", "WAITING_USER"].includes(job.state);
    if (canResume || !terminalStates.has(job.state)) {
      const button = document.createElement("button");
      button.className = "button small";
      button.type = "button";
      button.textContent = canResume ? "Tiếp tục tải" : job.state === "CANCEL_REQUESTED" ? "Đang dừng…" : "Hủy tải";
      button.disabled = busyJobs.has(job.jobId) || job.state === "CANCEL_REQUESTED";
      button.addEventListener("click", () => actOnJob(job.jobId, canResume ? "resume" : "cancel"));
      card.actions.append(button);
    }
  }
}

window.addEventListener("beforeunload", () => {
  leaving = true;
  for (const timer of polls.values()) clearTimeout(timer);
  for (const controller of requests) controller.abort();
});
try {
  const saved = JSON.parse(localStorage.getItem(savedJobsKey) ?? "[]");
  if (Array.isArray(saved)) {
    for (const id of [...new Set(saved)].slice(-50)) {
      if (typeof id === "string" && /^[0-9a-f-]{36}$/.test(id)) pollJob(id);
    }
  }
} catch { }
