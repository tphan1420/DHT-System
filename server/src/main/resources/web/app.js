"use strict";

// Preview-only UI: file selection stays in memory; no network requests or fake jobs.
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
  if (added) notify(`Đã chọn ${added} file. Chưa gửi lên node vì HTTP API chưa được tích hợp.`);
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
