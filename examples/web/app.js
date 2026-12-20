const byId = (id) => document.getElementById(id);

function makeCell(value, className = "") {
  const cell = document.createElement("td");
  cell.textContent = value;
  if (className) cell.className = className;
  return cell;
}

function makeEmptyRow(target, columns, message) {
  const row = document.createElement("tr");
  const cell = makeCell(message, "empty-cell");
  cell.colSpan = columns;
  row.append(cell);
  target.replaceChildren(row);
}

function formatTime(value) {
  if (!value) return "—";
  return new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" })
    .format(new Date(value));
}

async function request(path, options = {}) {
  const response = await fetch(path, options);
  const data = await response.json();
  if (!response.ok && response.status !== 422) {
    throw new Error(data.error || `Request failed (${response.status})`);
  }
  return { data, ok: response.ok };
}

function renderState(state) {
  const summary = state.summary;
  byId("metric-delivered").textContent = summary.delivered;
  byId("metric-rejected").textContent = summary.rejected;
  byId("metric-audit").textContent = summary.auditEntries;
  byId("metric-duplicates").textContent = summary.duplicateSkips;
  byId("dlq-count").textContent = summary.deadLetters;

  const auditBadge = byId("audit-status");
  auditBadge.className = `chain-badge ${summary.auditChainValid ? "is-valid" : "is-invalid"}`;
  auditBadge.replaceChildren();
  const badgeDot = document.createElement("span");
  badgeDot.className = "badge-dot";
  auditBadge.append(badgeDot, document.createTextNode(summary.auditChainValid ? " Audit chain intact" : " Audit chain invalid"));

  const activityRows = byId("activity-rows");
  byId("activity-count").textContent = `${state.activity.length} recent event${state.activity.length === 1 ? "" : "s"}`;
  if (!state.activity.length) {
    makeEmptyRow(activityRows, 5, "No events yet. Send one to start the trace.");
  } else {
    activityRows.replaceChildren(...state.activity.map((item) => {
      const row = document.createElement("tr");
      row.append(makeCell(formatTime(item.time)), makeCell(item.requestId), makeCell(item.status));
      const resultCell = document.createElement("td");
      const result = document.createElement("span");
      result.className = `result-pill ${item.result}`;
      result.textContent = item.reasonCode ? `${item.result} · ${item.reasonCode}` : item.result;
      resultCell.append(result);
      row.append(resultCell);
      const traceCell = document.createElement("td");
      const traceButton = document.createElement("button");
      traceButton.type = "button";
      traceButton.className = "trace-link";
      traceButton.textContent = `${item.traceId.slice(0, 8)}…`;
      traceButton.setAttribute("aria-label", `Show trace ${item.traceId}`);
      traceButton.addEventListener("click", () => renderTrace(item.traceId, state.traces));
      traceCell.append(traceButton);
      row.append(traceCell);
      return row;
    }));
  }

  const deliveryRows = byId("delivery-rows");
  if (!state.deliveries.length) {
    makeEmptyRow(deliveryRows, 3, "No messages delivered.");
  } else {
    deliveryRows.replaceChildren(...state.deliveries.map((item) => {
      const row = document.createElement("tr");
      row.append(makeCell(item.requestId), makeCell(item.status), makeCell(formatTime(item.receivedAt)));
      return row;
    }));
  }

  const dlqRows = byId("dlq-rows");
  if (!state.deadLetterRecords.length) {
    makeEmptyRow(dlqRows, 3, "No dead letters.");
  } else {
    dlqRows.replaceChildren(...state.deadLetterRecords.map((item) => {
      const row = document.createElement("tr");
      row.append(makeCell(item.reasonCode), makeCell(item.component), makeCell(formatTime(item.failedAt)));
      return row;
    }));
  }

  byId("trace-count").textContent = state.traces.reduce((total, item) => total + item.spans.length, 0);
  if (state.traces.length) renderTrace(state.traces[0].traceId, state.traces);
}

function renderTrace(traceId, traces) {
  const trace = traces.find((item) => item.traceId === traceId);
  if (!trace) return;
  byId("trace-caption").textContent = `${trace.requestId} · ${trace.status} · ${trace.result}`;
  byId("trace-id").textContent = trace.traceId;
  byId("trace-count").textContent = trace.spans.length;
  const list = byId("span-list");
  if (!trace.spans.length) {
    const empty = document.createElement("li");
    empty.className = "span-empty";
    empty.textContent = "No spans recorded for this event";
    list.replaceChildren(empty);
    return;
  }
  list.replaceChildren(...trace.spans.map((span) => {
    const item = document.createElement("li");
    item.className = "span-item";
    const name = document.createElement("strong");
    name.textContent = span.name;
    const component = document.createElement("small");
    component.textContent = span.component;
    item.append(name, component);
    return item;
  }));
}

async function refreshState() {
  const { data } = await request("/api/state");
  renderState(data);
}

async function sendEvent(requestId, status) {
  byId("action-message").textContent = "Submitting through the OIF gateway…";
  const { data, ok } = await request("/api/events", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ requestId, status }),
  });
  renderState(data.state);
  byId("action-message").textContent = data.event.reasonCode
    ? `Rejected at the boundary: ${data.event.reasonCode}.`
    : data.event.result === "duplicate"
      ? "Duplicate detected; the consumer side effect was skipped."
      : "Event accepted and runtime state refreshed.";
  return ok;
}

byId("event-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.currentTarget.querySelector("button[type='submit']");
  button.disabled = true;
  try {
    await sendEvent(byId("request-id").value, byId("event-status").value);
  } catch (error) {
    byId("action-message").textContent = error.message;
  } finally {
    button.disabled = false;
  }
});

byId("resend-button").addEventListener("click", async () => {
  const button = byId("resend-button");
  button.disabled = true;
  try {
    await sendEvent(byId("request-id").value, byId("event-status").value);
  } catch (error) {
    byId("action-message").textContent = error.message;
  } finally {
    button.disabled = false;
  }
});

byId("invalid-button").addEventListener("click", async () => {
  const button = byId("invalid-button");
  button.disabled = true;
  try {
    await sendEvent(byId("request-id").value, "lost");
  } catch (error) {
    byId("action-message").textContent = error.message;
  } finally {
    button.disabled = false;
  }
});

byId("run-demo").addEventListener("click", async (event) => {
  const button = event.currentTarget;
  const status = byId("demo-status");
  button.disabled = true;
  status.textContent = "RUNNING";
  status.classList.remove("is-error");
  byId("demo-output").textContent = "Starting fresh demo process…";
  try {
    const { data } = await request("/api/demo", { method: "POST" });
    byId("demo-output").textContent = data.output || data.error || "Demo finished without output.";
    status.textContent = data.returnCode === 0 ? "COMPLETE" : "FAILED";
    status.classList.toggle("is-error", data.returnCode !== 0);
  } catch (error) {
    byId("demo-output").textContent = error.message;
    status.textContent = "FAILED";
    status.classList.add("is-error");
  } finally {
    button.disabled = false;
  }
});

document.querySelectorAll(".nav-link").forEach((link) => {
  link.addEventListener("click", () => {
    document.querySelectorAll(".nav-link").forEach((item) => item.classList.remove("is-active"));
    link.classList.add("is-active");
  });
});

refreshState().catch((error) => {
  byId("action-message").textContent = `Could not connect to the local runtime: ${error.message}`;
});