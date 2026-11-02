"use strict";

const fileInput = document.querySelector("#file-input");
const selectedList = document.querySelector("#selected-files");
const dropZone = document.querySelector("#drop-zone");
const uploadButton = document.querySelector("#upload-files");
const uploadEntries = new Map();
let selectedFiles = [];
let sending = false;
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
    const entry = uploadEntries.get(file);
    detail.textContent = `${formatBytes(file.size)} · ${entry ? entry.message : "Đã chọn, chưa gửi"}`;
    name.append(detail);
    if (entry?.job?.fileId) appendFileId(name, entry.job.fileId);
    const remove = document.createElement("button");
    remove.className = "remove-file";
    remove.type = "button";
    remove.textContent = "×";
    remove.disabled = sending || Boolean(entry?.polling);
    remove.setAttribute("aria-label", `Bỏ chọn ${file.name}`);
    remove.addEventListener("click", () => {
      selectedFiles.splice(index, 1);
      renderSelectedFiles();
    });
    item.append(name, remove);
    selectedList.append(item);
  });
  uploadButton.disabled = sending || !selectedFiles.some(file => !uploadEntries.has(file));
  uploadButton.textContent = sending ? "Đang gửi…" : "Gửi lên node";
  renderUploadJobs();
}

function appendFileId(parent, fileId) {
  const code = document.createElement("code");
  code.className = "upload-file-id";
  code.textContent = `File ID: ${fileId}`;
  parent.append(code);
}

function renderUploadJobs() {
  const list = document.querySelector("#upload-jobs");
  list.replaceChildren();
  document.querySelector("#upload-jobs-empty").hidden = uploadEntries.size > 0;
  document.querySelector('.nav-item[href="#jobs"] .nav-tag').textContent = uploadEntries.size || "—";
  for (const [file, entry] of uploadEntries) {
    const item = document.createElement("li");
    const name = document.createElement("strong");
    name.textContent = file.name;
    const status = document.createElement("p");
    status.textContent = entry.message;
    item.append(name, status);
    if (entry.job) {
      const jobId = document.createElement("small");
      jobId.textContent = `Job: ${entry.job.jobId}`;
      item.append(jobId);
      if (entry.job.fileId) appendFileId(item, entry.job.fileId);
    }
    if (entry.paused) {
      const retry = document.createElement("button");
      retry.type = "button";
      retry.className = "button small";
      retry.textContent = "Kiểm tra lại tác vụ";
      retry.addEventListener("click", () => { void followJob(file, entry); });
      item.append(retry);
    }
    list.append(item);
  }
}

async function readApiResponse(response) {
  let result;
  try { result = await response.json(); }
  catch { throw new Error(`Node trả dữ liệu không hợp lệ (HTTP ${response.status}).`); }
  if (!response.ok) {
    const error = new Error(result.message || result.error || `HTTP ${response.status}`);
    error.status = response.status;
    throw error;
  }
  return result;
}

function jobMessage(job) {
  const local = job.localStored ? "Đã lưu và xác minh bản local. " : "";
  if (job.state === "CANCELLED") return `${local}Tác vụ đã dừng.`;
  if (job.state === "FAILED") return `${local}Tác vụ lỗi: ${job.error?.message || job.error?.code || "Không rõ lỗi"}.`;
  if (job.state !== "COMPLETE") {
    return `${local}${job.state === "QUEUED" ? "Đã nhận tác vụ" : "Đang xử lý"} · ${formatBytes(job.verifiedBytes)} đã xác minh.`;
  }
  const announce = {
    PUBLISHED: `Đã công bố DHT tới ${job.announceSucceeded}/${job.announceAttempted} node.`,
    PARTIAL: `Công bố DHT một phần: ${job.announceSucceeded}/${job.announceAttempted} node.`,
    FAILED: "Công bố DHT thất bại.",
    LOCAL_ONLY: "Chưa có node khác để công bố DHT.",
    NOT_STARTED: "Chưa công bố DHT."
  };
  return `${local}${announce[job.announceState] || "Chưa rõ kết quả DHT."}`
    + (job.announceError ? ` ${job.announceError}` : "");
}

async function followJob(file, entry) {
  if (entry.polling) return;
  entry.polling = true;
  entry.paused = false;
  renderSelectedFiles();
  try {
    while (true) {
      const response = await fetch(`/api/jobs/${entry.job.jobId}`, { signal: AbortSignal.timeout(15000) });
      const job = await readApiResponse(response);
      if (job.jobId !== entry.job.jobId || job.kind !== "UPLOAD") throw new Error("Job trả về không khớp.");
      entry.job = job;
      entry.message = jobMessage(job);
      renderSelectedFiles();
      if (["COMPLETE", "FAILED", "CANCELLED"].includes(job.state)) break;
      // Wait after each response: there is never more than one poll in flight for this job.
      await new Promise(resolve => setTimeout(resolve, 1000));
    }
  } catch (error) {
    entry.paused = true;
    entry.message = `${entry.job.localStored ? "Đã lưu bản local. " : ""}Chưa lấy được trạng thái mới: ${error.message} Bấm kiểm tra lại trong Tác vụ; không cần gửi lại file.`;
  } finally {
    entry.polling = false;
    renderSelectedFiles();
  }
}

async function uploadSelectedFiles() {
  if (sending) return;
  const files = selectedFiles.filter(file => !uploadEntries.has(file));
  if (!files.length) return;
  sending = true;
  renderSelectedFiles();
  try {
    for (const file of files) {
      const entry = { message: "Đang gửi lên node…", job: null, polling: false, paused: false };
      uploadEntries.set(file, entry);
      renderSelectedFiles();
      try {
        const response = await fetch("/api/uploads", {
          method: "POST",
          headers: { "Content-Type": "application/octet-stream", "X-File-Name": encodeURIComponent(file.name) },
          body: file,
          signal: AbortSignal.timeout(610000)
        });
        const job = await readApiResponse(response);
        if (response.status !== 202 || job.kind !== "UPLOAD"
            || !/^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(job.jobId)) {
          throw new Error("Node chưa trả về job upload hợp lệ.");
        }
        entry.job = job;
        entry.message = jobMessage(job);
        void followJob(file, entry);
      } catch (error) {
        entry.message = error.status
          ? `Node từ chối upload (HTTP ${error.status}): ${error.message}. Bỏ chọn rồi chọn lại nếu muốn gửi lại.`
          : `Chưa xác nhận nhận tác vụ: ${error.message} Không tự gửi lại; nếu lỗi mạng, node có thể đã nhận file.`;
        notify(`Không xác nhận được upload “${file.name}”. Xem chi tiết trong Tác vụ.`);
      }
      renderSelectedFiles();
    }
  } finally {
    sending = false;
    renderSelectedFiles();
  }
}

uploadButton.addEventListener("click", () => { void uploadSelectedFiles(); });

function selectFiles(files) {
  if (sending) { notify("Chờ gửi xong các file đang chọn trước khi thêm file mới."); return; }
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
  if (added) notify(`Đã chọn ${added} file. Bấm “Gửi lên node” để upload.`);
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

document.querySelector("#download-form").addEventListener("submit", event => {
  event.preventDefault();
  const input = document.querySelector("#file-id");
  const feedback = document.querySelector("#id-feedback");
  const valid = /^[0-9a-f]{64}$/.test(input.value.trim());
  input.setAttribute("aria-invalid", String(!valid));
  feedback.classList.toggle("error", !valid);
  feedback.textContent = valid
    ? "File ID đúng định dạng. Chưa tìm provider hoặc tạo tác vụ tải."
    : "Cần đúng 64 ký tự hex thường: 0–9 và a–f.";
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
renderSelectedFiles();
