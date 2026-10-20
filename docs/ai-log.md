# AI Usage Log

> **Mandatory** — see [`INSTRUCTION.md` §7](../INSTRUCTION.md#7-ai-usage-policy).
> Record the AI interactions that **mattered** — ones that produced or shaped design, code, tests or documentation
> that ended up in this repository. A few lines each is enough; you do not need to log every prompt.
>
> Write entries **as you go** (right after the session). The AI assistant configuration in this repo asks your
> assistant to remind you and to suggest a draft entry — but the "what we kept / verified" column must be yours.

---

## Log

| # | Date | Member | Tool / model | Task — what you asked | What AI produced | What you kept, changed or rejected — and how you verified it | Files |
|:-:|------|--------|--------------|-----------------------|------------------|---------------------------------------------------------------|-------|
| 1 | 17/10/2026 | Phan Tiến Thành | Gemini | Khởi tạo thông tin nhóm (Step 6) và hoàn thiện mục Team, Problem & Idea trong README.md | Soạn thảo bảng thông tin nhóm (lớp INT1433 - 06), tóm tắt bài toán chia sẻ file P2P KadShare, các thách thức kỹ thuật cốt lõi và bảng tóm tắt kiến trúc | Giữ lại toàn bộ nội dung tiếng Anh kỹ thuật cho README.md; kiểm tra đối chiếu thông tin thành viên và hiển thị Markdown | `README.md` |
| 2 | 18/10/2026 | Phan Tiến Thành | Claude | Hoàn thiện bản đề xuất Milestone 1 (docs/proposal.md) | Rà soát cấu trúc 10 mục theo tiêu chí A1, tối ưu bảng so sánh giải pháp và phân công trách nhiệm các module | Đồng ý mô hình 2 tầng giao thức (UDP cho DHT và TCP cho chunk); thống nhất phân công Thành phụ trách DHT/Docker/Test, Hải phụ trách TCP/UI | `docs/proposal.md` |
---

## Notable Interactions

Describe **2–5 interactions that shaped the project** (a design decision, a hard bug, a rejected suggestion).
These are likely oral-defense topics.

### N1. *(Title)*

- **Member / date / tool:**
- **Prompt (key excerpt):**
- **What the AI suggested:**
- **What we decided and why:**
- **What the AI got wrong or missed (if anything):**
